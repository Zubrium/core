package repositories

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"sort"
	"time"

	appstorage "github.com/Zubrium/core/v3/application/storage"
	"github.com/Zubrium/core/v3/domain/access"
	storage "github.com/Zubrium/core/v3/domain/files"
	objectdomain "github.com/Zubrium/core/v3/domain/storage"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	objectinfra "github.com/Zubrium/core/v3/infrastructure/storage"
	"github.com/google/uuid"
)

// UploadNew reserves a new immutable object row, streams its bytes to private
// object storage, then publishes the object and idempotency result atomically.
func UploadNew(ctx context.Context, pool sqldb.Pool, store ObjectWriter, actor access.Principal, class storage.Class, requestKey string, groups []string, metadata map[string]string, maxMetadataBytes int64, contentType string, size int64, expectedSHA256 string, body io.Reader) (uuid.UUID, error) {
	return uploadNew(ctx, pool, store, actor, class, requestKey, groups, metadata, maxMetadataBytes, contentType, size, expectedSHA256, body, nil, nil)
}

func uploadNew(ctx context.Context, pool sqldb.Pool, store ObjectWriter, actor access.Principal, class storage.Class, requestKey string, groups []string, metadata map[string]string, maxMetadataBytes int64, contentType string, size int64, expectedSHA256 string, body io.Reader, blocks *objectdomain.BlockConfig, replicas *objectinfra.ReplicaWriter) (uuid.UUID, error) {
	if !class.Valid() || pool == nil || store == nil || !actor.Active || body == nil || size < 0 || !appstorage.ValidUUID(requestKey) || !appstorage.ValidGroups(groups) || !appstorage.ValidContentType(contentType) {
		return uuid.Nil, errors.New("invalid upload")
	}
	if !appstorage.ValidMetadata(metadata, maxMetadataBytes) {
		return uuid.Nil, errors.New("invalid upload metadata")
	}
	if replicas != nil && blocks == nil {
		return uuid.Nil, objectdomain.ErrInvalid
	}
	var blockHasher *objectdomain.BlockHasher
	if blocks != nil {
		if !blocks.Valid() || size > int64(blocks.BlockBytes)*int64(blocks.MaxBlocks) {
			return uuid.Nil, objectdomain.ErrInvalid
		}
		var err error
		blockHasher, err = objectdomain.NewBlockHasher(blocks.BlockBytes, blocks.MaxBlocks)
		if err != nil {
			return uuid.Nil, err
		}
	}
	var expectedDigest []byte
	if expectedSHA256 != "" {
		var checksumErr error
		expectedDigest, checksumErr = parseSHA256(expectedSHA256)
		if checksumErr != nil {
			return uuid.Nil, errors.New("invalid expected upload checksum")
		}
	}
	principalID, err := uuid.Parse(actor.ID)
	if err != nil || principalID == uuid.Nil {
		return uuid.Nil, ErrUnauthorized
	}
	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return uuid.Nil, err
	}
	requestID, _ := uuid.Parse(requestKey)
	groupCopy := append([]string(nil), groups...)
	sort.Strings(groupCopy)
	descriptor, err := json.Marshal(struct {
		Class          storage.Class     `json:"class"`
		Groups         []string          `json:"groups"`
		Metadata       map[string]string `json:"metadata"`
		ContentType    string            `json:"contentType"`
		Size           int64             `json:"size"`
		ExpectedSHA256 string            `json:"expectedSha256,omitempty"`
	}{class, groupCopy, metadata, contentType, size, expectedSHA256})
	if err != nil {
		return uuid.Nil, err
	}
	descriptorHash := sha256.Sum256(descriptor)

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	requestLock := "core-upload:" + principalID.String() + ":" + requestID.String()
	if err := sqldb.LockAdvisory(ctx, conn, requestLock); err != nil {
		conn.Release()
		return uuid.Nil, err
	}
	locks := []string{requestLock}
	defer func() { sqldb.ReleaseAdvisoryLocks(conn, locks) }()
	accessTx, err := conn.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	if err := requireUploadAccess(ctx, accessTx, principalID, groups); err != nil {
		_ = accessTx.Rollback(context.Background())
		return uuid.Nil, err
	}
	if err := accessTx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}

	var existingHash []byte
	var existingID, existingState string
	err = conn.QueryRow(ctx, `SELECT request_hash,COALESCE(object_id::text,''),state FROM uploads.requests WHERE user_id=$1 AND request_key=$2`, principalID, requestID).
		Scan(&existingHash, &existingID, &existingState)
	requestExists := err == nil
	if err != nil && !errors.Is(err, sqldb.ErrNoRows) {
		return uuid.Nil, err
	}
	if requestExists {
		if existingState == "pending" {
			// The request lock is held for the entire upload. Acquiring it
			// proves the previous attempt has ended, even if its final
			// database transaction failed or the process stopped.
			if !bytes.Equal(existingHash, descriptorHash[:]) {
				return uuid.Nil, storage.ErrRequestConflict
			}
			previousID, err := uuid.Parse(existingID)
			if err != nil || previousID == uuid.Nil {
				return uuid.Nil, errors.New("invalid interrupted upload object id")
			}
			var previousKey string
			if err := conn.QueryRow(ctx, `SELECT object_key::text FROM files.objects WHERE id=$1 AND state='pending'`, previousID).Scan(&previousKey); err != nil {
				return uuid.Nil, fmt.Errorf("resolve interrupted upload: %w", err)
			}
			if !appstorage.ValidUUID(previousKey) {
				return uuid.Nil, errors.New("invalid interrupted upload object key")
			}
			if err := sqldb.LockAdvisory(ctx, conn, previousKey); err != nil {
				return uuid.Nil, err
			}
			locks = append(locks, previousKey)
			if err := failInterruptedUpload(ctx, conn, principalID, requestID, previousID); err != nil {
				return uuid.Nil, err
			}
			existingState = "failed"
		}
		switch existingState {
		case "deleted":
			return uuid.Nil, storage.ErrRequestDeleted
		case "ready":
			return compareIdempotentBody(body, size, descriptorHash, existingHash, existingID)
		case "failed":
			if !bytes.Equal(existingHash, descriptorHash[:]) {
				return uuid.Nil, storage.ErrRequestConflict
			}
		default:
			return uuid.Nil, errors.New("invalid upload request state")
		}
	}

	objectID, err := uuid.NewRandom()
	if err != nil {
		return uuid.Nil, err
	}
	objectKey, err := uuid.NewRandom()
	if err != nil {
		return uuid.Nil, err
	}
	if err := sqldb.LockAdvisory(ctx, conn, objectKey.String()); err != nil {
		return uuid.Nil, err
	}
	locks = append(locks, objectKey.String())

	tx, err := conn.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := requireUploadAccess(ctx, tx, principalID, groups); err != nil {
		return uuid.Nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO files.objects(id,object_key,metadata,content_type,size_bytes,file_class,revision,state)
		VALUES($1,$2,$3::jsonb,$4,$5,$6,1,'pending')`, objectID, objectKey, string(metadataJSON), contentType, size, string(class)); err != nil {
		return uuid.Nil, err
	}
	for _, target := range replicas.TargetIDsFor(objectKey.String()) {
		if _, err := tx.Exec(ctx, `INSERT INTO files.replica_targets(object_id,target_id,confirmed,generation) VALUES($1,$2,false,1)`, objectID, target); err != nil {
			return uuid.Nil, err
		}
	}
	for _, group := range groups {
		if _, err := tx.Exec(ctx, `INSERT INTO files.memberships(object_id,group_key) VALUES($1,$2)`, objectID, group); err != nil {
			return uuid.Nil, err
		}
	}
	if !requestExists {
		if _, err := tx.Exec(ctx, `INSERT INTO uploads.requests(user_id,request_key,request_hash,object_id,state)
			VALUES($1,$2,$3,$4,'pending')`, principalID, requestID, descriptorHash[:], objectID); err != nil {
			return uuid.Nil, err
		}
	} else {
		if _, err := tx.Exec(ctx, `UPDATE uploads.requests SET object_id=$3,state='pending',request_hash=$4,updated_at=now()
			WHERE user_id=$1 AND request_key=$2 AND state='failed'`, principalID, requestID, objectID, descriptorHash[:]); err != nil {
			return uuid.Nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}

	bodyHash := sha256.New()
	var hashWriter io.Writer = bodyHash
	if blockHasher != nil {
		hashWriter = io.MultiWriter(bodyHash, blockHasher)
	}
	var confirmed []string
	if replicas != nil {
		var writeErr error
		confirmed, writeErr = replicas.Write(ctx, objectKey.String(), io.TeeReader(body, hashWriter), size, contentType)
		if writeErr != nil {
			return uuid.Nil, fmt.Errorf("upload replicas: %w", writeErr)
		}
	} else {
		if absent, err := putObject(ctx, store, objectKey.String(), io.TeeReader(body, hashWriter), size, contentType); err != nil {
			if absent {
				if markErr := failInterruptedUpload(ctx, conn, principalID, requestID, objectID); markErr != nil {
					return uuid.Nil, fmt.Errorf("upload failed: %v; mark reservation: %w", err, markErr)
				}
			}
			// An uncertain object remains pending for recovery. Never delete it
			// before checking whether the write reached the store.
			return uuid.Nil, fmt.Errorf("upload object: %w", err)
		}
	}

	if expectedDigest != nil && !bytes.Equal(bodyHash.Sum(nil), expectedDigest) {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if replicas != nil {
			_ = replicas.DeleteReplicas(cleanupCtx, objectKey.String(), replicas.TargetIDsFor(objectKey.String()))
		} else {
			_ = store.Delete(cleanupCtx, objectKey.String())
		}
		_, markErr := conn.Exec(cleanupCtx, `UPDATE files.objects SET state='failed',updated_at=now() WHERE id=$1 AND state='pending'`, objectID)
		if markErr == nil {
			_, markErr = conn.Exec(cleanupCtx, `UPDATE uploads.requests SET state='failed',updated_at=now() WHERE user_id=$1 AND request_key=$2 AND object_id=$3`, principalID, requestID, objectID)
		}
		cancel()
		if markErr != nil {
			return uuid.Nil, fmt.Errorf("checksum mismatch; mark failed reservation: %w", markErr)
		}
		return uuid.Nil, storage.ErrChecksumMismatch
	}
	requestHash := combineUploadHash(descriptorHash, bodyHash)
	finalTx, err := conn.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = finalTx.Rollback(context.Background()) }()
	if err := requireUploadAccess(ctx, finalTx, principalID, groups); err != nil {
		_ = finalTx.Rollback(context.Background())
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if replicas != nil {
			_ = replicas.DeleteReplicas(cleanupCtx, objectKey.String(), replicas.TargetIDsFor(objectKey.String()))
		} else {
			_ = store.Delete(cleanupCtx, objectKey.String())
		}
		_, markErr := conn.Exec(cleanupCtx, `UPDATE files.objects SET state='failed',updated_at=now() WHERE id=$1 AND state='pending'`, objectID)
		if markErr == nil {
			_, markErr = conn.Exec(cleanupCtx, `UPDATE uploads.requests SET state='failed',updated_at=now() WHERE user_id=$1 AND request_key=$2 AND object_id=$3`, principalID, requestID, objectID)
		}
		cancel()
		if markErr != nil {
			return uuid.Nil, fmt.Errorf("upload authorization at commit: %v; mark failed reservation: %w", err, markErr)
		}
		return uuid.Nil, fmt.Errorf("upload authorization at commit: %w", err)
	}
	if expectedDigest == nil {
		// Callers without an expected digest still persist the computed digest.
		// Verified callers must present the digest they committed against.
		expectedDigest = bodyHash.Sum(nil)
	}
	for _, target := range confirmed {
		tag, err := finalTx.Exec(ctx, `UPDATE files.replica_targets SET confirmed=true WHERE object_id=$1 AND target_id=$2`, objectID, target)
		if err != nil {
			return uuid.Nil, err
		}
		if tag.RowsAffected() != 1 {
			return uuid.Nil, errors.New("replica placement lost")
		}
	}
	if blockHasher != nil {
		manifest, e := blockHasher.Finish()
		if e != nil || manifest.Size != size || !bytes.Equal(manifest.SHA256[:], expectedDigest) || !manifest.Valid() {
			return uuid.Nil, storage.ErrChecksumMismatch
		}
		hashes := make([]byte, 0, len(manifest.Blocks)*32)
		for _, sum := range manifest.Blocks {
			hashes = append(hashes, sum[:]...)
		}
		if _, e = finalTx.Exec(ctx, `INSERT INTO files.block_manifests(object_id,block_bytes,hashes) VALUES($1,$2,$3)`, objectID, manifest.BlockBytes, hashes); e != nil {
			return uuid.Nil, e
		}
	}
	tag, err := finalTx.Exec(ctx, `UPDATE files.objects SET state='ready',sha256=$2,updated_at=now() WHERE id=$1 AND state='pending'`, objectID, expectedDigest)
	if err != nil {
		return uuid.Nil, err
	}
	if tag.RowsAffected() != 1 {
		return uuid.Nil, errors.New("upload reservation lost")
	}
	tag, err = finalTx.Exec(ctx, `UPDATE uploads.requests SET request_hash=$3,state='ready',updated_at=now()
		WHERE user_id=$1 AND request_key=$2 AND object_id=$4 AND state='pending'`, principalID, requestID, requestHash, objectID)
	if err != nil {
		return uuid.Nil, err
	}
	if tag.RowsAffected() != 1 {
		return uuid.Nil, errors.New("upload request reservation lost")
	}
	if _, err := finalTx.Exec(ctx, `SELECT pg_notify('core_cache_invalidation',$1)`, objectID.String()); err != nil {
		return uuid.Nil, err
	}
	if err := finalTx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	return objectID, nil
}

// Preserve the abandoned object for normal recovery cleanup. Both records
// change atomically while the request and object locks exclude active writers.
func failInterruptedUpload(ctx context.Context, conn sqldb.Conn, principalID, requestID, objectID uuid.UUID) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	tag, err := tx.Exec(ctx, `UPDATE files.objects SET state='failed',updated_at=now() WHERE id=$1 AND state='pending'`, objectID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return storage.ErrUploadInProgress
	}
	tag, err = tx.Exec(ctx, `UPDATE uploads.requests SET state='failed',updated_at=now()
		WHERE user_id=$1 AND request_key=$2 AND object_id=$3 AND state='pending'`, principalID, requestID, objectID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return storage.ErrUploadInProgress
	}
	return tx.Commit(ctx)
}

func requireUploadAccess(ctx context.Context, tx sqldb.Tx, principalID uuid.UUID, groups []string) error {
	if err := requireActivePrincipal(ctx, tx, principalID); err != nil {
		return err
	}
	for _, group := range groups {
		if err := requireGroupWriteForActive(ctx, tx, principalID, group); err != nil {
			return err
		}
	}
	return nil
}

func compareIdempotentBody(body io.Reader, size int64, descriptorHash [32]byte, storedHash []byte, objectID string) (uuid.UUID, error) {
	if size < 0 || body == nil {
		return uuid.Nil, storage.ErrRequestConflict
	}
	bodyHash := sha256.New()
	count, err := io.Copy(bodyHashWriter{bodyHash}, io.LimitReader(body, size+1))
	if err != nil {
		return uuid.Nil, fmt.Errorf("check idempotent upload body: %w", err)
	}
	if count != size {
		return uuid.Nil, storage.ErrRequestConflict
	}
	var extra [1]byte
	n, err := body.Read(extra[:])
	if n != 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return uuid.Nil, storage.ErrRequestConflict
	}
	want := combineUploadHash(descriptorHash, bodyHash)
	if !bytes.Equal(want, storedHash) {
		return uuid.Nil, storage.ErrRequestConflict
	}
	id, err := uuid.Parse(objectID)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, errors.New("invalid stored upload result")
	}
	return id, nil
}

type bodyHashWriter struct{ hash.Hash }

func combineUploadHash(descriptor [32]byte, body hash.Hash) []byte {
	combined := sha256.New()
	_, _ = combined.Write(descriptor[:])
	_, _ = combined.Write(body.Sum(nil))
	return combined.Sum(nil)
}
