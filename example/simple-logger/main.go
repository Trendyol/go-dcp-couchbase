package main

import (
	"os"

	dcpcouchbase "github.com/Trendyol/go-dcp-couchbase"
	"github.com/rs/zerolog"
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

func createLogger() zerolog.Logger {
	zerolog.MessageFieldName = "msg"
	zerolog.LevelFieldName = "logLevel"
	zerolog.TimestampFieldName = "timestamp"

	return zerolog.New(os.Stdout).
		Level(zerolog.ErrorLevel).
		With().
		Timestamp().
		Logger()
}
