package server

import (
	ctx "context"
	"io"
	"log"

	lru "github.com/hashicorp/golang-lru/v2"
	cserv "github.com/shikibu-z/cserv-go/idl"
	"google.golang.org/grpc"
)

type cacheServer struct {
	// cache server rpc protocol
	cserv.UnimplementedCacheServiceServer

	// cache utility
	cacheStruct *lru.Cache[string, []byte]
}

func NewCacheServer() *cacheServer {
	initCacheStruct, _ := lru.New[string, []byte](config.CacheCapacity)

	return &cacheServer{
		cacheStruct: initCacheStruct,
	}
}

func RegisterCacheService(grpcServer *grpc.Server, csvc *cacheServer) {
	cserv.RegisterCacheServiceServer(grpcServer, csvc)
}

func fetchGCP(cid string) (blob []byte, err error) {
	// read from gcp
	gcsRdr, err := gcsClient.Bucket(config.GCSBucket).Object(cid).NewReader(ctx.Background())
	if err != nil {
		log.Fatalf("Fail to create gcs reader: %v", err)
		return nil, err
	}
	defer gcsRdr.Close()

	blob, err = io.ReadAll(gcsRdr)
	// read sanity check for debug
	if config.DEBUG {
		log.Printf("Download from GCS: %s, length: %d", cid, len(blob))
	}

	return blob, nil
}

func (cs *cacheServer) DoGet(req *cserv.CacheRequest, stream cserv.CacheService_DoGetServer) (err error) {
	var blob []byte
	var hit bool

	blob, hit = cs.cacheStruct.Get(req.Cid)
	if !hit {
		if blob, err = fetchGCP(req.Cid); err != nil {
			log.Fatalf("Failed to fetch from GCS for CID %s: %v", req.Cid, err)
			return err
		}
		cs.cacheStruct.Add(req.Cid, blob)
	}

	response := &cserv.CacheResponse{Cache: blob}
	if err = stream.Send(response); err != nil {
		log.Fatalf("Failed to stream cache response for CID %s: %v", req.Cid, err)
		return err
	}

	return nil
}
