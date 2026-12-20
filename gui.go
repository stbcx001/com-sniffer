// Web GUI：本地 HTTP 服务 + WebSocket 实时推送
// 无参数启动进入此模式，自动打开浏览器，提供图形化配置与实时数据捕获界面。
package main

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"go.bug.st/serial"
)

//go:embed web/*
var webFS embed.FS

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// WSMessage 推送到前端的消息
type WSMessage struct {
	Type string      `json:"type"` // frame / log / status / stats / error / toast
	Data interface{} `json:"data"`
}

// GUIApp 图形界面应用状态
type GUIApp struct {
	mu        sync.Mutex
	sniffer   *Sniffer
	clients   map[*websocket.Conn]bool
	clientsMu sync.Mutex
	logFile   string
}

func (a *GUIApp) broadcast(msg WSMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	a.clientsMu.Lock()
	defer a.clientsMu.Unlock()
	for c := range a.clients {
		c.SetWriteDeadline(time.Now().Add(1 * time.Second))
		if err := c.WriteMessage(websocket.TextMessage, data); err != nil {
			c.Close()
			delete(a.clients, c)
		}
	}
}

// RunGUI 启动 Web GUI
func RunGUI() error {
	app := &GUIApp{clients: make(map[*websocket.Conn]bool)}

	// 提前初始化 Sniffer（回调广播到前端 + 写日志文件），Start 时再注入配置
	app.sniffer = NewSniffer(SnifferConfig{},
		func(f Frame) {
			app.broadcast(WSMessage{Type: "frame", Data: f})
			app.appendLog(formatFrameLine(f))
		},
		func(msg string) {
			app.broadcast(WSMessage{Type: "log", Data: msg})
		},
		func(msg string) {
			app.broadcast(WSMessage{Type: "error", Data: msg})
		},
	)

	mux := http.NewServeMux()

	// 首页
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		data, err := fs.ReadFile(webFS, "web/index.html")
		if err != nil {
			http.Error(w, "页面加载失败: "+err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(data)
	})

	// WebSocket
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		app.clientsMu.Lock()
		app.clients[conn] = true
		app.clientsMu.Unlock()
		app.broadcast(WSMessage{Type: "status", Data: app.sniffer.IsRunning()})
		st := app.sniffer.Stats()
		app.broadcast(WSMessage{Type: "stats", Data: st})

		defer func() {
			app.clientsMu.Lock()
			delete(app.clients, conn)
			app.clientsMu.Unlock()
			conn.Close()
		}()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				break
			}
		}
	})

	// 列出真实串口
	mux.HandleFunc("/api/ports", func(w http.ResponseWriter, r *http.Request) {
		ports, err := serial.GetPortsList()
		if err != nil {
			jsonErr(w, err.Error())
			return
		}
		jsonOK(w, ports)
	})

	// 启动桥接
	mux.HandleFunc("/api/bridge/start", func(w http.ResponseWriter, r *http.Request) {
		if app.sniffer.IsRunning() {
			jsonErr(w, "桥接已在运行")
			return
		}
		var cfg SnifferConfig
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&cfg); err != nil {
			jsonErr(w, "参数解析失败: "+err.Error())
			return
		}
		app.sniffer.SetConfig(cfg)
		// 设置日志文件
		if err := app.setLogFile(cfg); err != nil {
			jsonErr(w, err.Error())
			return
		}
		if err := app.sniffer.Start(); err != nil {
			jsonErr(w, err.Error())
			return
		}
		app.broadcast(WSMessage{Type: "status", Data: true})
		jsonOK(w, "ok")
	})

	// 停止桥接
	mux.HandleFunc("/api/bridge/stop", func(w http.ResponseWriter, r *http.Request) {
		app.sniffer.Stop()
		app.broadcast(WSMessage{Type: "status", Data: false})
		st := app.sniffer.Stats()
		app.broadcast(WSMessage{Type: "stats", Data: st})
		jsonOK(w, "ok")
	})

	// 状态与统计
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		jsonOK(w, map[string]interface{}{
			"running": app.sniffer.IsRunning(),
			"stats":   app.sniffer.Stats(),
		})
	})

	addr := "127.0.0.1:18765"
	url := "http://" + addr + "/"
	fmt.Printf("串口桥接捕获工具 GUI 已启动: %s\n", url)

	// 定时推送统计
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if app.sniffer.IsRunning() {
				app.broadcast(WSMessage{Type: "stats", Data: app.sniffer.Stats()})
			}
		}
	}()

	// 监听端口（先绑定，确保浏览器打开时服务已就绪）
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("端口 %s 已被占用（程序是否已在运行？）: %w", addr, err)
	}
	srv := &http.Server{Handler: mux}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	// 以 Chromium 内核浏览器的应用窗口模式打开（无地址栏，独立窗口）
	proc, err := openAppWindow(url)
	if err != nil {
		// 找不到浏览器时回退到系统默认浏览器，并保持服务运行直到 Ctrl+C
		fmt.Fprintf(os.Stderr, "应用窗口启动失败: %v；改用默认浏览器\n", err)
		openBrowser(url)
		waitInterrupt()
		app.sniffer.Stop()
		srv.Close()
		return nil
	}

	// 等待应用窗口关闭，随即停止桥接与后台服务（退出进程）
	proc.Wait()
	app.sniffer.Stop()
	srv.Close()
	return nil
}

// waitInterrupt 等待 Ctrl+C / SIGTERM
func waitInterrupt() {
	sigch := make(chan os.Signal, 1)
	signal.Notify(sigch, os.Interrupt, syscall.SIGTERM)
	<-sigch
}

// openAppWindow 用本机 Chromium 内核浏览器（Chrome 优先、Edge 次之）以 --app 模式打开独立窗口
func openAppWindow(url string) (*os.Process, error) {
	binary := findChromium()
	if binary == "" {
		return nil, fmt.Errorf("未找到 Chrome 或 Edge 浏览器")
	}
	// 独立的用户数据目录，避免与已打开的浏览器实例合并；窗口关闭后进程随之退出
	profile := filepath.Join(os.TempDir(), "comsniffer-webview-profile")
	// Chrome/Edge 会把 --app 窗口尺寸记在 profile 里，导致下次启动时 --window-size 被缓存值覆盖。
	// 每次启动前清掉，保证下面的窗口尺寸生效（app 模式无需保留历史状态）。
	_ = os.RemoveAll(profile)
	args := []string{
		"--app=" + url,
		"--user-data-dir=" + profile,
		"--window-size=1320,960",
		"--window-position=60,40",
		"--no-first-run",
		"--no-default-browser-check",
		"--disable-extensions",
		"--disable-background-networking",
	}
	cmd := exec.Command(binary, args...)
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd.Process, nil
}

// findChromium 查找本机 Chromium 内核浏览器可执行文件
func findChromium() string {
	candidates := []string{
		`C:\Program Files\Google\Chrome\Application\chrome.exe`,
		`C:\Program Files (x86)\Google\Chrome\Application\chrome.exe`,
		filepath.Join(os.Getenv("LOCALAPPDATA"), `Google\Chrome\Application\chrome.exe`),
		`C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe`,
		`C:\Program Files\Microsoft\Edge\Application\msedge.exe`,
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

// setLogFile 根据配置创建日志文件（注意：不要在此持锁调用 appendLog，会死锁）
func (a *GUIApp) setLogFile(cfg SnifferConfig) error {
	path, err := captureLogPath()
	if err != nil {
		return err
	}
	f, err := openLogFile(path)
	if err != nil {
		return err
	}
	f.WriteString(fmt.Sprintf("=== 会话开始 %s ===\n", time.Now().Format("2006-01-02 15:04:05")))
	f.Close()
	a.mu.Lock()
	a.logFile = path
	a.mu.Unlock()
	return nil
}

// appendLog 追加一行到日志文件
func (a *GUIApp) appendLog(line string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.logFile == "" {
		return
	}
	f, err := openLogFile(a.logFile)
	if err != nil {
		return
	}
	defer f.Close()
	f.WriteString(line + "\n")
}

// SetConfig 更新 Sniffer 配置（在 Start 前调用）
func (s *Sniffer) SetConfig(cfg SnifferConfig) {
	s.mu.Lock()
	s.cfg = cfg
	s.mu.Unlock()
}

func jsonOK(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "data": data})
}

func jsonErr(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusBadRequest)
	json.NewEncoder(w).Encode(map[string]interface{}{"ok": false, "error": msg})
}

func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	cmd.Start()
}
