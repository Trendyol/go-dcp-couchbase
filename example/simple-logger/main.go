package main

import (
	"log/slog"
	"os"

	dcpcouchbase "github.com/Trendyol/go-dcp-couchbase"
)

func main() {
	logger := createLogger()
	connector, err := dcpcouchbase.NewConnectorBuilder("config.yml").
		SetMapper(dcpcouchbase.DefaultMapper).
		SetLogger(logger).
		Build()
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}

func createLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelError,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			switch a.Key {
			case slog.LevelKey:
				a.Key = "logLevel"
			case slog.TimeKey:
				a.Key = "timestamp"
			}
			return a
		},
	}))
}
