package common

import (
	"encoding/json"
	"io"
	"log/slog"
	"os"

	"gopkg.in/natefinch/lumberjack.v2"
)

type LogConfig struct {
	FilePath   string `json:"file_path"`
	MaxSize    int    `json:"max_size"`
	MaxBackups int    `json:"max_backups"`
	MaxAge     int    `json:"max_age"`
	Compress   bool   `json:"compress"`
	Level      string `json:"level"`
	Output     string `json:"output"`
}

func InitLogger(filePath string) (err error) {
	conf := &LogConfig{
		// FilePath:   filePath,
		// MaxSize:    10,
		// MaxBackups: 7,
		// MaxAge:     1,
		// Compress:   true,
		// Level:      "DEBUG",
		// Output:     "file",
	}

	var file *os.File
	var byteValue []byte
	// Open the config file
	if file, err = os.Open(filePath); err != nil {
		return
	}
	defer file.Close()

	// Read the file contents
	if byteValue, err = io.ReadAll(file); err != nil {
		return
	}

	// Unmarshal JSON into the Config struct
	if err = json.Unmarshal(byteValue, &conf); err != nil {
		return
	}

	//设置日志级别
	var level = new(slog.LevelVar)
	switch conf.Level {
	case "DEBUG":
		level.Set(slog.LevelDebug)
	case "INFO":
		level.Set(slog.LevelInfo)
	case "WARN":
		level.Set(slog.LevelWarn)
	case "ERROR":
		level.Set(slog.LevelError)
	default:
		level.Set(slog.LevelInfo)
	}

	opts := &slog.HandlerOptions{Level: level, AddSource: true}
	//设置日志切割
	lumberjackLogger := &lumberjack.Logger{
		Filename:   conf.FilePath,   // 日志文件名
		MaxSize:    conf.MaxSize,    // 单个日志文件最大大小（MB）
		MaxBackups: conf.MaxBackups, // 最多保留多少个备份文件
		MaxAge:     conf.MaxAge,     // 文件最多保存多少天
		Compress:   conf.Compress,   // 是否压缩旧文件
	}
	//设置日志输出方式
	if conf.Output == "file" {
		//日志文件输出
		fileHandler := slog.NewJSONHandler(lumberjackLogger, opts)
		slog.SetDefault(slog.New(fileHandler))
	} else {
		//日志控制台输出
		consoleHandler := slog.NewJSONHandler(os.Stdout, opts)
		slog.SetDefault(slog.New(consoleHandler))
	}
	return
}
