package codexbridge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"
)

// Only the idempotent usage read retries transport failures. HTTP status
// codes, including the token refresh on 401, belong to FetchUsage.
func getUsage(client *http.Client, req *http.Request) (*http.Response, error) {
	res, err := tryUsage(client, req)
	ctx := req.Context()
	if err == nil || res != nil || ctx.Err() != nil || !retryUsageTransport(err) {
		return res, err
	}
	const pause = 250 * time.Millisecond
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(pause + rand.N(pause+1)):
	}

	// Preserve this account's proxy, dialer and TLS settings. A private
	// transport cannot draw another stale connection from the shared pool.
	fresh := *client
	tr := client.Transport
	if tr == nil {
		tr = http.DefaultTransport
	}
	switch base := tr.(type) {
	case *sidecarTransport:
		fresh.Transport = base.cloneDisableKeepAlives()
	case *codexTransport:
		fresh.Transport = base.cloneDisableKeepAlives()
	case *http.Transport:
		own := base.Clone()
		own.DisableKeepAlives = true
		fresh.Transport = own
	}
	retry := req.Clone(ctx)
	retry.Close = true
	return tryUsage(&fresh, retry)
}

func retryUsageTransport(err error) bool {
	var ue *url.Error
	var cert *tls.CertificateVerificationError
	var authority x509.UnknownAuthorityError
	var host x509.HostnameError
	var invalid x509.CertificateInvalidError
	return errors.As(err, &ue) && !errors.As(err, &cert) && !errors.As(err, &authority) &&
		!errors.As(err, &host) && !errors.As(err, &invalid)
}

// Two header waits and the pause fit within the caller's 20s budget.
// Once headers arrive, only the caller's deadline applies to the body.
func tryUsage(client *http.Client, req *http.Request) (*http.Response, error) {
	const wait = 8 * time.Second
	timeoutErr := fmt.Errorf("usage response headers timed out after %s", wait)
	ctx, cancel := context.WithCancelCause(req.Context())
	var finished atomic.Bool
	timer := time.AfterFunc(wait, func() {
		if finished.CompareAndSwap(false, true) {
			cancel(timeoutErr)
		}
	})
	res, err := client.Do(req.WithContext(ctx))
	won := finished.CompareAndSwap(false, true)
	timer.Stop()
	if !won {
		if res != nil && res.Body != nil {
			_ = res.Body.Close()
		}
		cancel(timeoutErr)
		return nil, &url.Error{Op: req.Method, URL: req.URL.String(), Err: timeoutErr}
	}
	if err != nil {
		cancel(nil)
		return res, err
	}
	res.Body = &usageBody{ReadCloser: res.Body, cancel: cancel}
	return res, nil
}

type usageBody struct {
	io.ReadCloser
	cancel context.CancelCauseFunc
}

func (b *usageBody) Close() error {
	defer b.cancel(nil)
	return b.ReadCloser.Close()
}
