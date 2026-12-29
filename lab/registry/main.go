// registry serves one OCI image, made of one static program, to the lab's
// Virtax. It is for tests alone: it takes nothing in and keeps nothing.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path"
	"strings"
)

func digest(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func main() {
	listen := flag.String("listen", "127.0.0.1:5000", "where to listen")
	program := flag.String("program", "", "the program, which the image runs")
	name := flag.String("name", "planarian/agent", "the image's name")
	architecture := flag.String("architecture", "amd64", "the program's architecture")
	flag.Parse()
	data, err := os.ReadFile(*program)
	if err != nil {
		log.Fatal(err)
	}
	file := path.Base(*program)
	var plain bytes.Buffer
	files := tar.NewWriter(&plain)
	if err := files.WriteHeader(&tar.Header{Name: file, Mode: 0o755, Size: int64(len(data))}); err != nil {
		log.Fatal(err)
	}
	if _, err := files.Write(data); err != nil {
		log.Fatal(err)
	}
	_ = files.Close()
	var layer bytes.Buffer
	zip, _ := gzip.NewWriterLevel(&layer, gzip.BestSpeed)
	_, _ = zip.Write(plain.Bytes())
	_ = zip.Close()

	config, _ := json.Marshal(map[string]any{
		"architecture": *architecture, "os": "linux",
		"config": map[string]any{"Entrypoint": []string{"/" + file}},
		"rootfs": map[string]any{"type": "layers", "diff_ids": []string{digest(plain.Bytes())}},
	})
	const media = "application/vnd.oci.image.manifest.v1+json"
	manifest, _ := json.Marshal(map[string]any{
		"schemaVersion": 2, "mediaType": media,
		"config": map[string]any{"mediaType": "application/vnd.oci.image.config.v1+json", "digest": digest(config), "size": len(config)},
		"layers": []any{map[string]any{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": digest(layer.Bytes()), "size": layer.Len()}},
	})
	blobs := map[string][]byte{digest(config): config, digest(layer.Bytes()): layer.Bytes()}

	http.HandleFunc("/v2/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/v2/")
		switch {
		case rest == "":
			w.WriteHeader(http.StatusOK)
		case strings.HasPrefix(rest, *name+"/manifests/"):
			w.Header().Set("Content-Type", media)
			w.Header().Set("Docker-Content-Digest", digest(manifest))
			w.Header().Set("Content-Length", fmt.Sprint(len(manifest)))
			if r.Method != http.MethodHead {
				_, _ = w.Write(manifest)
			}
		case strings.HasPrefix(rest, *name+"/blobs/") && blobs[path.Base(rest)] != nil:
			blob := blobs[path.Base(rest)]
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", fmt.Sprint(len(blob)))
			if r.Method != http.MethodHead {
				_, _ = w.Write(blob)
			}
		default:
			http.NotFound(w, r)
		}
	})
	log.Printf("%s/%s is %s", *listen, *name, digest(manifest))
	log.Fatal(http.ListenAndServe(*listen, nil))
}
