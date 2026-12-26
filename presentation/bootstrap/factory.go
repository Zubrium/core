package bootstrap

import (
	"context"
	"errors"

	"github.com/Zubrium/core/v2/domain/storage"
	localfs "github.com/Zubrium/core/v2/infrastructure/storage/fs"
	s3store "github.com/Zubrium/core/v2/infrastructure/storage/s3"
)

type Type string

const (
	TypeS3 Type = "s3"
	TypeFS Type = "fs"
)

type Config struct {
	Type      Type
	S3        s3store.S3Config
	Directory string
}

func Open(ctx context.Context, cfg Config) (storage.Store, error) {
	if ctx == nil {
		return nil, errors.New("object store context is required")
	}
	switch cfg.Type {
	case TypeS3:
		if cfg.Directory != "" {
			return nil, errors.New("filesystem directory is not valid for S3 object storage")
		}
		store, err := s3store.NewS3(ctx, cfg.S3)
		if err != nil {
			return nil, err
		}
		if err := store.RequirePrivate(ctx); err != nil {
			return nil, err
		}
		return store, nil
	case TypeFS:
		if cfg.S3.Endpoint != "" || cfg.S3.Region != "" || cfg.S3.Bucket != "" || cfg.S3.AccessKey != "" || cfg.S3.SecretKey != "" ||
			cfg.S3.PathStyle || cfg.S3.AllowInsecureHTTP || len(cfg.S3.InsecureAllowedHosts) != 0 || cfg.S3.MultipartPartBytes != 0 || cfg.S3.MultipartAbortTimeout != 0 || cfg.S3.PrivacyPolicy != "" || cfg.Directory == "" {
			return nil, errors.New("filesystem object storage requires only an explicit directory")
		}
		store, err := localfs.NewFS(cfg.Directory)
		if err != nil {
			return nil, err
		}
		if err := store.RequirePrivate(ctx); err != nil {
			_ = store.Close()
			return nil, err
		}
		return store, nil
	default:
		return nil, errors.New("explicit object store type must be s3 or fs")
	}
}
