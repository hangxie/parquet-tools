package io

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// s3UploadOptions gives the multipart abort its own context; by default it reuses the cancelled upload context and fails.
var s3UploadOptions = []func(*transfermanager.Options){
	func(o *transfermanager.Options) { o.FailTimeout = 10 * time.Second },
}

// abortWriter lets a failed write cancel a streaming upload before it commits.
type abortWriter struct {
	io.WriteCloser
	cancel context.CancelFunc
}

func (w *abortWriter) Close() error {
	err := w.WriteCloser.Close()
	w.cancel()
	return err
}

func (w *abortWriter) Abort() {
	// cancel before closing, so the upload fails instead of seeing end-of-data
	w.cancel()
	_ = w.WriteCloser.Close()
}

// FinishWrite writes the footer and closes; call it only on success, with AbortWrite deferred for every other exit.
func FinishWrite(ctx context.Context, pw fileWriter, uri string) error {
	if err := pw.CloseContext(ctx); err != nil {
		abortFile(pw.file())
		return fmt.Errorf("failed to end write [%s]: %w", uri, err)
	}
	if err := pw.file().Close(); err != nil {
		return fmt.Errorf("failed to close [%s]: %w", uri, err)
	}
	return nil
}

// AbortWrite closes without a footer, so a failed or panicking write never leaves a readable file.
func AbortWrite(pw fileWriter) {
	abortFile(pw.file())
}

// abortFile closes without a footer; local and HDFS leftovers stay where they are.
func abortFile(pf io.WriteCloser) {
	if w, ok := pf.(interface{ Abort() }); ok {
		w.Abort()
		return
	}
	_ = pf.Close()
}
