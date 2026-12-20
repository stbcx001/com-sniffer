@echo off
chcp 65001 >nul
set GOROOT=D:\Golang\go
set PATH=%GOROOT%\bin;%PATH%
set GOPATH=%USERPROFILE%\go
set GOBIN=
set GOPROXY=https://goproxy.cn,direct
cd /d %~dp0

echo ============================================
echo   编译串口桥接捕获工具
echo   Go: %GOROOT%\bin\go.exe
echo ============================================
"%GOROOT%\bin\go.exe" version
if errorlevel 1 (
    echo [错误] Go 工具链不可用，请确认已安装到 D:\Golang\go
    pause
    exit /b 1
)

echo.
echo [1/2] 下载依赖...
"%GOROOT%\bin\go.exe" mod tidy
if errorlevel 1 (
    echo [错误] 依赖下载失败，请检查网络或代理设置
    pause
    exit /b 1
)

echo.
echo [2/2] 编译程序（GUI 子系统无黑框 + 嵌入图标 rsrc.syso）...
"%GOROOT%\bin\go.exe" build -ldflags="-H=windowsgui" -o comsniffer.exe .
if errorlevel 1 (
    echo [错误] 编译失败
    pause
    exit /b 1
)

echo.
echo [完成] 已生成 comsniffer.exe
pause
