package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"strconv"
	"time"

	"github.com/JiaYuan-bot/woodb/idl"
	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/flight"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
)

type DataItemId int64

func (s *EngineServer) FetchPocket(item DataItemId) []arrow.Record {
	// start := time.Now()
	// Prepare request
	// dataID := item - item%8
	blockID := strconv.FormatInt(int64(item), 10)

	// Send DoGet requests to cache server
	ctx := context.Background()
	cClientIdx := int(item) % len(s.pockets)
	// cClientIdx := int(dataID) % len(s.pockets)
	cClient := s.pockets[cClientIdx]
	stream, err := cClient.DoGet(ctx, &idl.CacheRequest{Cid: blockID})
	if err != nil {
		log.Fatalf("Failed to get data from Flight server: %v", err)
	}

	start := time.Now()
	cacheResponse, _ := stream.Recv()
	parquetReader, _ := file.NewParquetReader(bytes.NewReader(cacheResponse.Cache))
	arrowReader, _ := pqarrow.NewFileReader(parquetReader,
		pqarrow.ArrowReadProperties{
			Parallel: true, BatchSize: 65536,
		}, memory.DefaultAllocator)
	reader, _ := arrowReader.GetRecordReader(context.Background(), nil, nil)

	var records []arrow.Record
	for {
		rec, recErr := reader.Read()
		if recErr != nil {
			if errors.Is(recErr, io.EOF) {
				break
			}
			log.Println(recErr)
		}
		new_rec := array.NewRecord(rec.Schema(), rec.Columns(), rec.NumRows())
		records = append(records, new_rec)
	}
	log.Println("[WORKER] Download time:", time.Since(start))

	return records
}

// Fetch data item from cache server
func (s *EngineServer) FetchData(item DataItemId) []arrow.Record {
	// start := time.Now()
	// Prepare request ticket
	dataID := strconv.FormatInt(int64(item), 10)
	ticket := &flight.Ticket{Ticket: []byte(dataID)}

	// Send DoGet requests to cache server
	ctx := context.Background()
	cClientIdx := int(item) % len(s.clients)
	cClient := s.clients[cClientIdx]
	stream, err := cClient.DoGet(ctx, ticket)
	if err != nil {
		log.Println("Failed to get data from Flight server:", err)
		return nil
	}

	// Read data stream, probably improve by integrating with calculator to avoid copy nblock
	reader, err := flight.NewRecordReader(stream)
	if err != nil {
		log.Println("Failed to create record reader:", err)
		return nil
	}
	// log.Println("[WORKER] Connection time:", time.Since(start))

	start := time.Now()
	var records []arrow.Record = nil
	for reader.Next() {
		block := reader.Record()
		nblock := array.NewRecord(block.Schema(), block.Columns(), block.NumRows())
		records = append(records, nblock)
	}
	log.Println("[WORKER] Download time:", time.Since(start))

	return records
}

// Fetch data item from GCP bucket as baseline
func (s *EngineServer) FetchGCP(item DataItemId) []arrow.Record {
	start := time.Now()
	// parse data item id and check cache
	dataID := strconv.FormatInt(int64(item), 10)
	records, cacheHit := s.cache.Get(dataID)
	// var records []arrow.Record = nil

	if cacheHit {
		log.Printf("[WORKER] Cache hit %v", dataID)
		return records
	} else {
		// TODO: probably use config instead of hardcode
		gcpReader, err := s.gClient.Bucket("cserv-1").Object(dataID).NewReader(context.Background())
		if err != nil {
			log.Fatalf("[WORKER] Fail getting gcp reader: %v", err)
		}
		defer gcpReader.Close()

		blob, err := io.ReadAll(gcpReader)
		// log.Println("dtime:", time.Since(start))
		if err != nil {
			log.Fatalf("[WORKER] Fail reading gcp: %v", err)
		}
		// log.Printf("[WORKER] Download %v, time: %v", dataID, time.Since(start))

		// c_start := time.Now()
		parquetReader, err := file.NewParquetReader(bytes.NewReader(blob))
		if err != nil {
			log.Fatalf("[WORKER] Fail getting parquet reader: %v", err)
		}
		defer parquetReader.Close()

		arrowReader, err := pqarrow.NewFileReader(parquetReader,
			pqarrow.ArrowReadProperties{
				Parallel: false, BatchSize: 65536,
			}, memory.DefaultAllocator)
		if err != nil {
			log.Fatalf("[WORKER] Fail getting arrow reader: %v", err)
		}

		reader, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
		if err != nil {
			log.Fatalf("[WORKER] Fail getting server reader: %v", err)
		}
		defer reader.Release()

		for {
			rec, recErr := reader.Read()
			if recErr != nil {
				if errors.Is(recErr, io.EOF) {
					break
				}
				log.Fatalln(recErr)
			}
			new_rec := array.NewRecord(rec.Schema(), rec.Columns(), rec.NumRows())
			records = append(records, new_rec)
		}
		log.Printf("[WORKER] Download %v, time: %v", dataID, time.Since(start))

		if gConf.LRULength > 1 {
			s.cache.Add(dataID, records)
		}
		return records
	}
}
