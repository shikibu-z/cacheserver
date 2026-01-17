package server

import (
	ctx "context"
	"encoding/json"
	"io"
	"log"
	"os"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
)

type csconfig struct {
	// fetch data from google cloud storage
	GCSBucket     string `json:"bucket_name"`
	CacheCapacity int    `json:"lru_length"`

	// prefetch cache request from coordinator
	CoorIP         string   `json:"coor_ip"`
	CoorPPort      int      `json:"coor_pport"`
	PrefSleep      int      `json:"pref_sleep"`
	CacheServerIPs []string `json:"cserv_ips"`

	// logging and debug
	LogFile string `json:"log_file"`
	DEBUG   bool   `json:"debug"`
}

var config csconfig

func LoadConfig() (err error) {
	var configFile *os.File
	var configBytes []byte

	if configFile, err = os.Open("config.json"); err != nil {
		return err
	}
	defer configFile.Close()

	if configBytes, err = io.ReadAll(configFile); err != nil {
		return err
	}

	if err = json.Unmarshal(configBytes, &config); err != nil {
		return err
	}

	return nil
}

func SetupLog() (err error) {
	var logFile *os.File

	if logFile, err = os.OpenFile(config.LogFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644); err != nil {
		return err
	}
	log.SetOutput(logFile)

	return nil
}

var gcsClient *storage.Client

func SetupGCSClient() (err error) {
	gcsClient, err = storage.NewClient(ctx.Background(), option.WithScopes(storage.ScopeReadOnly))
	return err
}
