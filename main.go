// 串口桥接捕获工具 (comsniffer)
//
// 两种用法：
//  1. 无参数启动：打开图形界面（本地网页 GUI）
//  2. 带参数启动：命令行桥接捕获
//
// 虚拟串口对由用户自行用 com0com 等工具配置，本工具只负责在
// 上联串口（用户软件连接的虚拟端）与下联串口（真实设备）之间转发并捕获。
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"go.bug.st/serial"
)

const appVersion = "2.1.0"

// Direction 标识数据流向
type Direction int

const (
	DirAppToDev Direction = iota // 用户软件 -> 设备（TX / 下行）
	DirDevToApp                  // 设备 -> 用户软件（RX / 上行）
)

func (d Direction) Tag() string {
	if d == DirAppToDev {
		return "TX"
	}
	return "RX"
}

func (d Direction) Desc() string {
	if d == DirAppToDev {
		return "APP→DEV"
	}
	return "DEV→APP"
}

// Options 命令行选项
type Options struct {
	Mode      string
	UpPort    string
	DownPort  string
	TCPIP     string
	TCPPort   int
	Baud      int
	DataBits  int
	StopBits  string
	Parity    string
	LogFile   string
	NoLogFile bool
	ShowHex   bool
	ShowASCII bool
	Timestamp bool
	ChunkMs   int
	Quiet     bool
}

func main() {
	// 无参数（或只有 -gui / --gui）→ GUI 模式
	args := os.Args[1:]
	if len(args) == 0 || (len(args) == 1 && (args[0] == "-gui" || args[0] == "--gui")) {
		if err := RunGUI(); err != nil {
			fmt.Fprintf(os.Stderr, "GUI 启动失败: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// 命令行模式
	opts := parseFlags()
	if err := runCLI(opts); err != nil {
		fmt.Fprintf(os.Stderr, "错误: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() Options {
	var opts Options
	flag.StringVar(&opts.Mode, "mode", "com", "桥接模式：com（串口到串口，默认）/ tcp（串口到 TCP，本机为客户端）")
	flag.StringVar(&opts.UpPort, "up", "", "上联串口：本工具连接的一端，即你的软件连接的虚拟串口（如 COM5）")
	flag.StringVar(&opts.DownPort, "down", "COM3", "下联真实串口：连接设备的端口（Mode=com 时用）")
	flag.StringVar(&opts.TCPIP, "tcp-ip", "", "终端 IP（Mode=tcp 时用）")
	flag.IntVar(&opts.TCPPort, "tcp-port", 0, "终端 TCP 端口号（Mode=tcp 时用）")
	flag.IntVar(&opts.Baud, "baud", 9600, "波特率")
	flag.IntVar(&opts.DataBits, "data", 8, "数据位 (5-8)")
	flag.StringVar(&opts.StopBits, "stop", "1", "停止位 (1 / 1.5 / 2)")
	flag.StringVar(&opts.Parity, "parity", "N", "校验位 (N/E/O/M/S)")
	flag.StringVar(&opts.LogFile, "log", "", "日志文件路径（默认自动生成 log/capture_日期时间.log）")
	flag.BoolVar(&opts.NoLogFile, "nolog", false, "不写入日志文件")
	flag.BoolVar(&opts.ShowHex, "hex", true, "显示 HEX 数据（默认开启，可用 -hex=false 关闭）")
	flag.BoolVar(&opts.ShowASCII, "ascii", true, "显示 ASCII 数据（默认开启）")
	flag.BoolVar(&opts.Timestamp, "ts", true, "显示时间戳（默认开启）")
	flag.IntVar(&opts.ChunkMs, "chunk", 50, "数据聚合时间(ms)，相邻数据合并为一帧显示")
	flag.BoolVar(&opts.Quiet, "quiet", false, "静默模式：仅在日志文件记录，不输出到控制台")
	listPorts := flag.Bool("list", false, "列出系统可用串口")
	showVer := flag.Bool("version", false, "显示版本信息")
	flag.Parse()

	if *showVer {
		fmt.Printf("串口桥接捕获工具 v%s\n", appVersion)
		os.Exit(0)
	}
	if *listPorts {
		listSerialPorts()
		os.Exit(0)
	}
	return opts
}

// runCLI 命令行桥接模式（复用 Sniffer 控制器）
func runCLI(opts Options) error {
	// 准备输出目标
	var writers []io.Writer
	if !opts.Quiet {
		writers = append(writers, os.Stdout)
	}
	if !opts.NoLogFile {
		logPath := opts.LogFile
		if logPath == "" {
			var err error
			logPath, err = captureLogPath()
			if err != nil {
				return fmt.Errorf("无法创建日志目录: %w", err)
			}
		}
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			return fmt.Errorf("无法创建日志文件 %s: %w", logPath, err)
		}
		defer f.Close()
		writers = append(writers, f)
		fmt.Printf("日志文件: %s\n", logPath)
	}
	if len(writers) == 0 {
		return fmt.Errorf("没有启用任何输出目标")
	}

	var mu sync.Mutex
	out := io.MultiWriter(writers...)

	cfg := SnifferConfig{
		Mode: opts.Mode, UpPort: opts.UpPort, DownPort: opts.DownPort,
		TCPIP: opts.TCPIP, TCPPort: opts.TCPPort, Baud: opts.Baud,
		DataBits: opts.DataBits, StopBits: opts.StopBits, Parity: opts.Parity,
		ChunkMs: opts.ChunkMs,
	}

	sniffer := NewSniffer(cfg,
		func(f Frame) {
			line := formatFrameLine(f)
			if !opts.ShowHex || !opts.ShowASCII {
				line = formatFrameLineCustom(f, opts.ShowHex, opts.ShowASCII, opts.Timestamp)
			}
			mu.Lock()
			fmt.Fprintln(out, line)
			mu.Unlock()
		},
		func(msg string) { fmt.Println(msg) },
		func(msg string) { fmt.Fprintln(os.Stderr, msg) },
	)

	if err := sniffer.Start(); err != nil {
		return err
	}

	if strings.EqualFold(opts.Mode, "tcp") {
		fmt.Printf("  你的软件 <%s>  <==>  本工具  <==>  TCP 客户端连接终端 %s:%d\n",
			opts.UpPort, opts.TCPIP, opts.TCPPort)
	}
	fmt.Println("桥接已建立，开始捕获数据（按 Ctrl+C 停止）...")
	fmt.Println(strings.Repeat("-", 60))

	sigch := make(chan os.Signal, 1)
	signal.Notify(sigch, os.Interrupt, syscall.SIGTERM)
	<-sigch
	fmt.Println("\n正在停止...")
	sniffer.Stop()
	printStats(sniffer.Stats())
	return nil
}

// formatFrameLineCustom 按选项定制文本行
func formatFrameLineCustom(f Frame, showHex, showASCII, showTS bool) string {
	var sb strings.Builder
	if showTS {
		sb.WriteString(f.Time)
		sb.WriteString("  ")
	}
	fmt.Fprintf(&sb, "[%s %s]  ", f.Dir, f.Desc)
	if showHex {
		sb.WriteString(f.Hex)
	}
	if showASCII {
		if showHex {
			sb.WriteString("  |  ")
		}
		sb.WriteString(f.ASCII)
	}
	return sb.String()
}

func printStats(s StatsSnapshot) {
	fmt.Println(strings.Repeat("-", 60))
	fmt.Println("捕获统计:")
	fmt.Printf("  APP→DEV(TX): %d 帧 / %d 字节\n", s.TxPkts, s.TxByte)
	fmt.Printf("  DEV→APP(RX): %d 帧 / %d 字节\n", s.RxPkts, s.RxByte)
	fmt.Printf("  错误: %d\n", s.Errors)
}

func listSerialPorts() {
	ports, err := serial.GetPortsList()
	if err != nil {
		fmt.Printf("获取串口列表失败: %v\n", err)
		return
	}
	if len(ports) == 0 {
		fmt.Println("未发现可用串口")
		return
	}
	fmt.Println("可用串口:")
	for _, p := range ports {
		fmt.Printf("  %s\n", p)
	}
}
