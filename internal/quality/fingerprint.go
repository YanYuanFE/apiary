package quality

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	lmfpd "github.com/Ikaleio/dubias/sdk/go"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
)

const (
	FingerprintBank = "dubias/0.4.0/0.0.1797620023779"
	dataFile        = "lmfpd-data-0.0.1797620023779.tgz"
	integrity       = "s6ybu38gevw1hVEMspVpCattvIKSaSMvXGMDsONzsIBn6HKV62U18bSYx05uyIxVv5oqWIy7/NT6WgjHWm2IZA=="
)

type Fingerprint struct {
	Prediction  string   `json:"prediction"`
	Family      string   `json:"family"`
	Probability *float64 `json:"probability"`
	BuiltAt     string   `json:"built_at"`
}

var detectorCache struct {
	sync.Mutex
	detector *lmfpd.Detector
}

// Only the public, versioned reference archive is downloaded. Offline installs
// may put the same archive in dataDir/quality. Never give the SDK a worker URL,
// conversation, credential or proxy. Verify before unpacking anything.
func detector(ctx context.Context, dataDir string) (*lmfpd.Detector, error) {
	detectorCache.Lock()
	defer detectorCache.Unlock()
	if detectorCache.detector != nil {
		return detectorCache.detector, nil
	}
	dir := filepath.Join(dataDir, "quality")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	file := filepath.Join(dir, dataFile)
	raw, err := os.ReadFile(file)
	missing := os.IsNotExist(err)
	if missing {
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, "GET", "https://registry.npmjs.org/lmfpd-data/-/"+dataFile, nil)
		if err != nil {
			return nil, err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return nil, errors.New("reference unavailable")
		}
		raw, err = io.ReadAll(io.LimitReader(res.Body, 10<<20))
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	d, err := loadReference(ctx, raw, dir)
	if err != nil {
		return nil, err
	}
	if missing {
		tmp, err := os.CreateTemp(dir, "download-*")
		if err == nil {
			defer os.Remove(tmp.Name())
			_, err = tmp.Write(raw)
			if tmp.Close() == nil && err == nil {
				_ = os.Rename(tmp.Name(), file)
			}
		}
	}
	detectorCache.detector = d
	return d, nil
}

func loadReference(ctx context.Context, raw []byte, dir string) (*lmfpd.Detector, error) {
	hash := sha512.Sum512(raw)
	if base64.StdEncoding.EncodeToString(hash[:]) != integrity {
		return nil, errors.New("reference integrity")
	}
	tmp, err := os.MkdirTemp(dir, "bank-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	archive := tar.NewReader(gz)
	var chunks bytes.Buffer
	for {
		h, err := archive.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch {
		case h.Name == "package/bundle.json":
			data, err := io.ReadAll(archive)
			if err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(tmp, "unified_bank.json"), data, 0600); err != nil {
				return nil, err
			}
		case strings.HasPrefix(h.Name, "package/chunks/shared_detector.bin."):
			if _, err := io.Copy(&chunks, archive); err != nil {
				return nil, err
			}
		}
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	data, err := dec.DecodeAll(chunks.Bytes(), nil)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(tmp, "shared_detector.bin"), data, 0600); err != nil {
		return nil, err
	}
	return lmfpd.Load(ctx, lmfpd.LoadOptions{Sources: []string{tmp}})
}

func (r Runner) fingerprint(ctx context.Context, run *Run) {
	d, err := detector(ctx, r.DataDir)
	if err != nil {
		run.Error = "reference_unavailable"
		return
	}
	challenges, err := lmfpd.GenerateChallenges(3)
	if err != nil {
		run.Error = "challenge_failed"
		return
	}
	var outputs []lmfpd.Output
	for i, c := range challenges {
		if r.Progress != nil {
			r.Progress(i, 3)
		}
		start := time.Now()
		s := Sample{ID: c.ID, Domain: "fingerprint", Round: 1, Status: "received"}
		out, err := r.request(ctx, run.Profile, &s, []object{{"role": "user", "content": c.Prompt}}, nil, uuid.NewString())
		run.add(s, start, err)
		if err != nil {
			return
		}
		var b strings.Builder
		for _, item := range out {
			if item["type"] != "message" {
				continue
			}
			parts, _ := item["content"].([]any)
			for _, part := range parts {
				m, _ := part.(object)
				if m["type"] == "output_text" {
					txt, _ := m["text"].(string)
					b.WriteString(txt)
				}
			}
		}
		outputs = append(outputs, lmfpd.Output{Text: b.String(), ExpectedCount: c.ExpectedCount})
	}
	a, err := d.Analyze(outputs, true)
	if err != nil || a.Decision != "scored" || a.UsedOutputs != 3 {
		run.Error = "unscorable"
		return
	}
	run.Fingerprint = &Fingerprint{Prediction: a.PredictionName, Family: a.FamilyPredictionName, Probability: a.Probability, BuiltAt: d.BuiltAt()}
}
