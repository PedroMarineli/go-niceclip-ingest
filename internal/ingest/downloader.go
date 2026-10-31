package ingest

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/pedro/go-niceclip-pkg/media"
	"github.com/pedro/go-niceclip-pkg/models"
	"github.com/pedro/go-niceclip-pkg/store"
)

var pctRegex = regexp.MustCompile(`(\d+(?:\.\d+)?)%`)

type IngestResult struct {
	VideoPath   string
	WavPath     string
	VideoHash   string
	VideoTitle  string
	DurationSec float64
	EnergyMap   *models.AudioEnergyMap
}

func HashSourceKey(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:])[:16]
}

// RunIngestPipeline executa download (yt-dlp com cache SHA-256 ou arquivo local),
// extrai o áudio WAV 16kHz mono e gera o AudioEnergyMap em Go puro.
func RunIngestPipeline(st *store.Store, req models.JobProcessRequest, onProgress func(pct float64, stage, msg string)) (*IngestResult, error) {
	var videoPath string
	var videoTitle string
	var videoHash string

	if req.FilePath != "" {
		onProgress(5.0, "Ingestão Local", "Localizando arquivo de vídeo local...")
		resolved := media.FindMediaFile(req.FilePath, st.DataDir, st.ExtraMediaPaths())
		if resolved == "" {
			return nil, fmt.Errorf("arquivo local não encontrado: %s", req.FilePath)
		}
		videoHash = HashSourceKey(resolved)
		stem := strings.TrimSuffix(filepath.Base(resolved), filepath.Ext(resolved))
		videoTitle = strings.ReplaceAll(stem, "_", " ")

		ext := strings.ToLower(filepath.Ext(resolved))
		if ext != ".mp4" && ext != ".webm" {
			mp4Target := filepath.Join(st.MediaDir, fmt.Sprintf("cached_%s.mp4", videoHash))
			if !fileExists(mp4Target) {
				onProgress(10.0, "Normalização MP4 Web", "Convertendo container/áudio para MP4 H.264/AAC compatível com navegador...")
				// Tenta remux rápido mantendo o stream de vídeo H.264 e convertendo apenas o áudio (ex: PCM -> AAC)
				remuxCmd := exec.Command("ffmpeg", "-y", "-i", resolved, "-c:v", "copy", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart", mp4Target)
				if err := remuxCmd.Run(); err != nil {
					// Fallback para recodificação completa ultrafast caso o codec de vídeo não seja H.264
					transCmd := exec.Command("ffmpeg", "-y", "-i", resolved, "-c:v", "libx264", "-preset", "ultrafast", "-crf", "22", "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart", mp4Target)
					if out, err2 := transCmd.CombinedOutput(); err2 != nil {
						return nil, fmt.Errorf("falha ao normalizar vídeo para MP4: %v (%s)", err2, string(out))
					}
				}
			}
			videoPath = mp4Target
		} else {
			videoPath = resolved
		}
	} else if req.VideoURL != "" {
		videoHash = HashSourceKey(req.VideoURL)
		cachedName := fmt.Sprintf("cached_%s.mp4", videoHash)
		cachedPath := filepath.Join(st.MediaDir, cachedName)

		if entry, ok := st.FindDownloadCacheEntry(videoHash); ok {
			if fp, ok := entry["file_path"].(string); ok && fileExists(fp) {
				videoPath = fp
				if t, ok := entry["title"].(string); ok && t != "" {
					videoTitle = t
				}
			}
		}
		if videoPath == "" && fileExists(cachedPath) {
			videoPath = cachedPath
			videoTitle = "Live Stream #" + videoHash[:6]
		}

		if videoPath != "" {
			onProgress(15.0, "Cache Hit SHA-256", fmt.Sprintf("Vídeo recuperado instantaneamente do cache (%s)!", filepath.Base(videoPath)))
		} else {
			onProgress(4.0, "Download yt-dlp", "Iniciando download de alta velocidade via yt-dlp...")
			dlPath, title, err := downloadWithYtDLP(req.VideoURL, cachedPath, st.GetConfig().YoutubeCookiesPath, func(dlPct float64) {
				mapped := 4.0 + (dlPct/100.0)*14.0
				onProgress(mapped, "Download yt-dlp", fmt.Sprintf("Baixando vídeo (%.0f%%)...", dlPct))
			})
			if err != nil {
				return nil, err
			}
			videoPath = dlPath
			videoTitle = title
			if info, err := os.Stat(videoPath); err == nil {
				st.SaveDownloadCacheEntry(videoHash, videoPath, info.Size(), map[string]interface{}{
					"url":             req.VideoURL,
					"file_path":       videoPath,
					"title":           videoTitle,
					"file_size_bytes": info.Size(),
				})
			}
		}
	} else {
		return nil, fmt.Errorf("nenhuma fonte de vídeo informada")
	}

	if videoTitle == "" {
		videoTitle = strings.TrimSuffix(filepath.Base(videoPath), filepath.Ext(videoPath))
	}

	durPtr := media.GetMediaDuration(videoPath)
	durSec := 60.0
	if durPtr != nil && *durPtr > 0 {
		durSec = *durPtr
	}

	// 2. Extração de Áudio WAV 16kHz Mono PCM 16-bit
	onProgress(19.0, "Extração Acústica WAV", "Extraindo faixa de áudio PCM 16kHz mono via FFmpeg...")
	wavPath := filepath.Join(st.CacheDir, fmt.Sprintf("cached_%s_16k.wav", videoHash))
	if !fileExists(wavPath) {
		cmd := exec.Command("ffmpeg",
			"-y",
			"-i", videoPath,
			"-vn",
			"-acodec", "pcm_s16le",
			"-ar", "16000",
			"-ac", "1",
			wavPath,
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("falha ao extrair WAV 16kHz: %v (%s)", err, string(out))
		}
	}

	// 3. Cálculo em Go puro do AudioEnergyMap (PCM 16-bit)
	onProgress(24.0, "Análise de Energia RMS", "Calculando mapa de energia acústica RMS em Go puro...")
	energyMap, err := ComputeWAVAudioEnergy(wavPath, 0.5)
	if err != nil {
		return nil, fmt.Errorf("falha ao calcular AudioEnergyMap: %w", err)
	}
	energyJSONPath := filepath.Join(st.CacheDir, fmt.Sprintf("cached_%s_audio_energy.json", videoHash))
	_ = SaveEnergyJSON(energyJSONPath, energyMap)

	onProgress(28.0, "Ingestão Concluída", fmt.Sprintf("Áudio WAV 16kHz e %d janelas RMS prontos!", len(energyMap.Points)))
	return &IngestResult{
		VideoPath:   videoPath,
		WavPath:     wavPath,
		VideoHash:   videoHash,
		VideoTitle:  videoTitle,
		DurationSec: durSec,
		EnergyMap:   energyMap,
	}, nil
}

func downloadWithYtDLP(videoURL, targetPath string, cookiesPath *string, onDlPct func(float64)) (string, string, error) {
	// Caso o usuário passe o caminho de um arquivo ou URL local de teste
	args := []string{
		"--no-playlist",
		"-f", "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/best[height<=1080][ext=mp4]/best",
		"--merge-output-format", "mp4",
		"--newline",
		"-o", targetPath,
	}
	if cookiesPath != nil && *cookiesPath != "" && fileExists(*cookiesPath) {
		args = append(args, "--cookies", *cookiesPath)
	}
	args = append(args, videoURL)

	cmd := exec.Command("yt-dlp", args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", "", err
	}
	var stderrBuf strings.Builder
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return "", "", fmt.Errorf("yt-dlp não disponível: %w", err)
	}

	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if matches := pctRegex.FindStringSubmatch(line); len(matches) == 2 {
			if p, err := strconv.ParseFloat(matches[1], 64); err == nil && onDlPct != nil {
				onDlPct(p)
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		return "", "", fmt.Errorf("erro no download yt-dlp: %v (%s)", err, stderrBuf.String())
	}
	return targetPath, "Live Stream (" + filepath.Base(targetPath) + ")", nil
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

