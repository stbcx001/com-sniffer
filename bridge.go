// 桥接控制器：可复用的透明转发 + 数据捕获核心
// 支持两种下联模式：COM（串口到串口）、TCP（串口到 TCP，本机为客户端）。
// CLI 与 GUI 两种模式共用此控制器，通过回调上报数据帧、日志行与状态。
package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.bug.st/serial"
)

// endpoint 统一读写端点：serial.Port 与 net.Conn 都满足此接口
type endpoint interface {
	Read([]byte) (int, error)
	Write([]byte) (int, error)
	Close() error
}

// Frame 一帧捕获数据（结构化，供 GUI 展示）
type Frame struct {
	Time  string `json:"time"`  // 时间戳
	Dir   string `json:"dir"`   // TX / RX
	Desc  string `json:"desc"`  // APP→DEV / DEV→APP
	Hex   string `json:"hex"`   // HEX 字符串（空格分隔）
	ASCII string `json:"ascii"` // ASCII 字符串
	Bytes int    `json:"bytes"` // 字节数
}

// SnifferConfig 桥接配置
type SnifferConfig struct {
	Mode     string `json:"Mode"`     // "com"（默认）或 "tcp"
	UpPort   string `json:"UpPort"`   // 上联串口：本工具连接的一端（用户软件连接的虚拟串口，如 COM5）
	DownPort string `json:"DownPort"` // 下联真实串口（Mode=com 时用，如 COM3）
	TCPIP    string `json:"TCPIP"`    // 终端 IP（Mode=tcp 时用）
	TCPPort  int    `json:"TCPPort"`  // 终端端口（Mode=tcp 时用）
	Baud     int    `json:"Baud"`
	DataBits int    `json:"DataBits"`
	StopBits string `json:"StopBits"`
	Parity   string `json:"Parity"`
	ChunkMs  int    `json:"ChunkMs"`
}

// Stats 内部累计统计
type Stats struct {
	TxBytes int64
	RxBytes int64
	TxPkts  int64
	RxPkts  int64
	Errors  int64
}

// StatsSnapshot 统计快照
type StatsSnapshot struct {
	TxPkts int64 `json:"txPkts"`
	TxByte int64 `json:"txBytes"`
	RxPkts int64 `json:"rxPkts"`
	RxByte int64 `json:"rxBytes"`
	Errors int64 `json:"errors"`
}

// Sniffer 桥接控制器
type Sniffer struct {
	mu          sync.Mutex
	cfg         SnifferConfig
	stats       *Stats
	done        chan struct{}
	wg          sync.WaitGroup
	stopOnce    sync.Once
	readTimeout time.Duration
	upEP        endpoint
	downEP      endpoint
	running     bool

	// 回调（在转发 goroutine 中调用，调用方需自行保证线程安全）
	onFrame func(Frame)
	onLog   func(string) // 状态/提示文本行
	onError func(string)
}

// NewSniffer 创建桥接控制器
func NewSniffer(cfg SnifferConfig, onFrame func(Frame), onLog func(string), onError func(string)) *Sniffer {
	if onFrame == nil {
		onFrame = func(Frame) {}
	}
	if onLog == nil {
		onLog = func(string) {}
	}
	if onError == nil {
		onError = func(string) {}
	}
	return &Sniffer{cfg: cfg, onFrame: onFrame, onLog: onLog, onError: onError, stats: &Stats{}}
}

// Start 启动桥接
func (s *Sniffer) Start() error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return fmt.Errorf("桥接已在运行")
	}
	s.mu.Unlock()

	cfg := s.cfg
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = "com"
	}
	if mode != "com" && mode != "tcp" {
		return fmt.Errorf("无效的模式 %q（应为 com 或 tcp）", cfg.Mode)
	}
	if cfg.UpPort == "" {
		return fmt.Errorf("请指定上联串口 -up（如 COM5）")
	}
	if cfg.ChunkMs <= 0 {
		cfg.ChunkMs = 50
	}
	chunk := time.Duration(cfg.ChunkMs) * time.Millisecond

	// 上联串口参数（虚拟串口）
	serialMode := &serial.Mode{BaudRate: cfg.Baud, DataBits: cfg.DataBits}
	switch cfg.StopBits {
	case "1":
		serialMode.StopBits = serial.OneStopBit
	case "1.5":
		serialMode.StopBits = serial.OnePointFiveStopBits
	case "2":
		serialMode.StopBits = serial.TwoStopBits
	default:
		return fmt.Errorf("无效的停止位 %q", cfg.StopBits)
	}
	switch strings.ToUpper(cfg.Parity) {
	case "N":
		serialMode.Parity = serial.NoParity
	case "E":
		serialMode.Parity = serial.EvenParity
	case "O":
		serialMode.Parity = serial.OddParity
	case "M":
		serialMode.Parity = serial.MarkParity
	case "S":
		serialMode.Parity = serial.SpaceParity
	default:
		return fmt.Errorf("无效的校验位 %q", cfg.Parity)
	}

	// 先打开上联串口（用户软件连接的虚拟口）
	upPort, err := serial.Open(normalizePort(cfg.UpPort), serialMode)
	if err != nil {
		return fmt.Errorf("打开上联串口 %s 失败: %w", cfg.UpPort, err)
	}
	upPort.SetReadTimeout(chunk)

	// 打开下联端点：COM 串口 或 TCP 客户端
	var downEP endpoint
	var downDesc string
	if mode == "tcp" {
		if strings.TrimSpace(cfg.TCPIP) == "" {
			upPort.Close()
			return fmt.Errorf("TCP 模式请指定终端 IP")
		}
		if cfg.TCPPort <= 0 || cfg.TCPPort > 65535 {
			upPort.Close()
			return fmt.Errorf("TCP 模式端口号无效: %d", cfg.TCPPort)
		}
		addr := net.JoinHostPort(strings.TrimSpace(cfg.TCPIP), strconv.Itoa(cfg.TCPPort))
		conn, derr := net.DialTimeout("tcp", addr, 5*time.Second)
		if derr != nil {
			upPort.Close()
			return fmt.Errorf("连接终端 TCP %s 失败: %w", addr, derr)
		}
		downEP = conn
		downDesc = fmt.Sprintf("TCP客户端→%s", addr)
	} else {
		if strings.TrimSpace(cfg.DownPort) == "" {
			upPort.Close()
			return fmt.Errorf("COM 模式请指定下联串口 -down（如 COM3）")
		}
		if strings.EqualFold(normalizePort(cfg.UpPort), normalizePort(cfg.DownPort)) {
			upPort.Close()
			return fmt.Errorf("上联串口与下联串口不能相同")
		}
		downPort, derr := serial.Open(normalizePort(cfg.DownPort), serialMode)
		if derr != nil {
			upPort.Close()
			return fmt.Errorf("打开下联串口 %s 失败: %w", cfg.DownPort, derr)
		}
		downPort.SetReadTimeout(chunk)
		downEP = downPort
		downDesc = normalizePort(cfg.DownPort)
	}

	// TCP 的读超时下限，避免过于频繁的空轮询
	tcpTimeout := chunk
	if tcpTimeout < 200*time.Millisecond {
		tcpTimeout = 200 * time.Millisecond
	}

	s.mu.Lock()
	s.upEP = upPort
	s.downEP = downEP
	s.done = make(chan struct{})
	s.stats = &Stats{}
	s.readTimeout = tcpTimeout
	s.stopOnce = sync.Once{}
	s.running = true
	s.mu.Unlock()

	s.onLog(fmt.Sprintf("桥接已建立: 串口 %s <-> %s（%d,%d%s%s）",
		normalizePort(cfg.UpPort), downDesc, cfg.Baud, cfg.DataBits, cfg.StopBits, strings.ToUpper(cfg.Parity)))
	if mode == "tcp" {
		s.onLog("TCP 客户端模式：本工具主动连接终端，你的软件连上联虚拟串口")
	}

	s.wg.Add(2)
	go s.forward(upPort, downEP, DirAppToDev)
	go s.forward(downEP, upPort, DirDevToApp)
	return nil
}

// Stop 停止桥接
func (s *Sniffer) Stop() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	s.running = false
	done := s.done
	up, down := s.upEP, s.downEP
	s.mu.Unlock()

	if done != nil {
		close(done)
	}
	if up != nil {
		up.Close()
	}
	if down != nil {
		down.Close()
	}
	s.wg.Wait()
	s.onLog("桥接已停止")
}

// requestStop 由转发 goroutine 检测到致命错误时调用，异步停止整个桥接（避免在 wg 内死锁）
func (s *Sniffer) requestStop(reason string) {
	s.stopOnce.Do(func() {
		s.onLog(reason)
		go s.Stop()
	})
}

// IsRunning 是否正在运行
func (s *Sniffer) IsRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running
}

// Stats 获取统计快照
func (s *Sniffer) Stats() StatsSnapshot {
	return StatsSnapshot{
		TxPkts: atomic.LoadInt64(&s.stats.TxPkts),
		TxByte: atomic.LoadInt64(&s.stats.TxBytes),
		RxPkts: atomic.LoadInt64(&s.stats.RxPkts),
		RxByte: atomic.LoadInt64(&s.stats.RxBytes),
		Errors: atomic.LoadInt64(&s.stats.Errors),
	}
}

// forward 从 src 读取，转发到 dst，并上报数据帧
func (s *Sniffer) forward(src, dst endpoint, dir Direction) {
	defer s.wg.Done()
	buf := make([]byte, 4096)
	for {
		select {
		case <-s.done:
			return
		default:
		}

		// net.Conn 的读超时是绝对时间，每次读前刷新
		if nc, ok := src.(net.Conn); ok && s.readTimeout > 0 {
			nc.SetReadDeadline(time.Now().Add(s.readTimeout))
		}

		n, err := src.Read(buf)
		if n > 0 {
			data := buf[:n]
			if _, werr := dst.Write(data); werr != nil {
				s.onError(fmt.Sprintf("转发失败(%s): %v", dir.Desc(), werr))
				atomic.AddInt64(&s.stats.Errors, 1)
				s.requestStop("对端写入失败，桥接已停止")
				return
			}
			s.emitFrame(data, dir)
		}
		if err != nil {
			select {
			case <-s.done:
				return
			default:
			}
			// TCP 读超时属正常轮询
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			if errors.Is(err, os.ErrClosed) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
				return
			}
			s.onError(fmt.Sprintf("读取失败(%s): %v", dir.Desc(), err))
			atomic.AddInt64(&s.stats.Errors, 1)
			s.requestStop("连接断开，桥接已停止")
			return
		}
	}
}

// emitFrame 构造数据帧并上报，同时更新统计
func (s *Sniffer) emitFrame(data []byte, dir Direction) {
	if len(data) == 0 {
		return
	}
	if dir == DirAppToDev {
		atomic.AddInt64(&s.stats.TxBytes, int64(len(data)))
		atomic.AddInt64(&s.stats.TxPkts, 1)
	} else {
		atomic.AddInt64(&s.stats.RxBytes, int64(len(data)))
		atomic.AddInt64(&s.stats.RxPkts, 1)
	}

	var hb, ab strings.Builder
	for i, b := range data {
		if i > 0 {
			hb.WriteByte(' ')
		}
		fmt.Fprintf(&hb, "%02X", b)
		if b >= 0x20 && b <= 0x7e {
			ab.WriteByte(b)
		} else {
			ab.WriteByte('.')
		}
	}
	s.onFrame(Frame{
		Time:  time.Now().Format("2006-01-02 15:04:05.000"),
		Dir:   dir.Tag(),
		Desc:  dir.Desc(),
		Hex:   hb.String(),
		ASCII: ab.String(),
		Bytes: len(data),
	})
}

// formatFrameLine 将数据帧格式化为文本行（CLI / 日志文件用）
func formatFrameLine(f Frame) string {
	return fmt.Sprintf("%s  [%s %s]  %s  |  %s", f.Time, f.Dir, f.Desc, f.Hex, f.ASCII)
}

// logDir 返回可执行文件同级的 log 目录（不存在则创建）
func logDir() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(filepath.Dir(exe), "log")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", err
	}
	return dir, nil
}

// captureLogPath 生成 log/capture_日期时间.log 的完整路径
func captureLogPath() (string, error) {
	dir, err := logDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, fmt.Sprintf("capture_%s.log", time.Now().Format("20060102_150405"))), nil
}

// openLogFile 以追加模式打开日志文件（自动创建所在目录）
func openLogFile(path string) (*os.File, error) {
	if d := filepath.Dir(path); d != "" && d != "." {
		if err := os.MkdirAll(d, 0755); err != nil {
			return nil, err
		}
	}
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
}

// normalizePort 规范化串口名，确保 COM 前缀
func normalizePort(p string) string {
	p = strings.TrimSpace(p)
	if !strings.HasPrefix(strings.ToUpper(p), "COM") {
		p = "COM" + p
	}
	return p
}
