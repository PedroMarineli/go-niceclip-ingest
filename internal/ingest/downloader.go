package ingest

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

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
	IsLive      bool
	EnergyMap   *models.AudioEnergyMap
}

type VideoProbeMeta struct {
	Title      string  `json:"title"`
	IsLive     bool    `json:"is_live"`
	LiveStatus string  `json:"live_status"`
	Duration   float64 `json:"duration"`
	Uploader   string  `json:"uploader"`
}

func HashSourceKey(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:])[:16]
}

// ProbeVideoURL consulta metadados reais (título, duração e se está AO VIVO) via yt-dlp.
func ProbeVideoURL(ctx context.Context, videoURL string, cookiesPath *string) VideoProbeMeta {
	args := []string{
		"--no-playlist",
		"--dump-single-json",
		"--no-warnings",
		"--socket-timeout", "15",
	}
	if cookiesPath != nil && *cookiesPath != "" && fileExists(*cookiesPath) {
		args = append(args, "--cookies", *cookiesPath)
	}
	args = append(args, videoURL)

	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(probeCtx, "yt-dlp", args...)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return VideoProbeMeta{}
	}
	var meta VideoProbeMeta
	if err := json.Unmarshal(out, &meta); err != nil {
		return VideoProbeMeta{}
	}
	if meta.LiveStatus == "is_live" {
		meta.IsLive = true
	}
	return meta
}

// RunIngestPipeline executa download (yt-dlp multi-thread com telemetria de fase e cache SHA-256 ou arquivo local),
// extrai o áudio WAV 16kHz mono com progresso em tempo real e gera o AudioEnergyMap em Go puro.
func RunIngestPipeline(ctx context.Context, st *store.Store, req models.JobProcessRequest, onProgress func(pct float64, stage, msg string)) (*IngestResult, error) {
	var videoPath string
	var videoTitle string
	var videoHash string
	cfg := st.GetConfig()

	if req.IsLiveStream {
		return nil, fmt.Errorf("transmissões ao vivo ativas não são suportadas; por favor, utilize a URL de um VOD concluído ou faça o upload de um arquivo MP4")
	}

	if req.FilePath != "" {
		onProgress(5.0, "Ingestão Local", "Localizando arquivo de vídeo local...")
		resolved := media.FindMediaFile(req.FilePath, st.DataDir, st.ExtraMediaPaths())
		if resolved == "" {
			return nil, fmt.Errorf("arquivo local não encontrado: %s", req.FilePath)
		}
		videoHash = HashSourceKey(resolved)
		stem := strings.TrimSuffix(filepath.Base(resolved), filepath.Ext(resolved))
		videoTitle = strings.ReplaceAll(stem, "_", " ")

		mp4Target := filepath.Join(st.MediaDir, fmt.Sprintf("cached_%s.mp4", videoHash))
		onProgress(10.0, "Validação de Codec", "Verificando compatibilidade de codecs H.264/AAC...")
		compatPath, err := EnsureCompatibleCodecs(ctx, resolved, mp4Target, onProgress)
		if err != nil {
			return nil, fmt.Errorf("falha ao validar/transcodificar codecs do arquivo local: %w", err)
		}
		videoPath = compatPath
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
		}

		if videoPath != "" {
			if videoTitle == "" {
				videoTitle = "Live Stream #" + videoHash[:6]
			}
			onProgress(16.0, "Cache Hit SHA-256", fmt.Sprintf("Vídeo recuperado instantaneamente do cache (%s)!", videoTitle))
		} else {
			onProgress(3.0, "Inspeção de Stream", "Consultando manifesto da transmissão via yt-dlp...")
			meta := ProbeVideoURL(ctx, req.VideoURL, cfg.YoutubeCookiesPath)
			if meta.Title != "" {
				videoTitle = meta.Title
			}
			if meta.IsLive || req.IsLiveStream {
				return nil, fmt.Errorf("transmissões ao vivo ativas não são suportadas; por favor, utilize a URL de um VOD concluído ou faça o upload de um arquivo MP4")
			}

			onProgress(4.0, "Download yt-dlp", fmt.Sprintf("Iniciando download multi-thread (%s)...", firstNonEmpty(videoTitle, req.VideoURL)))
			dlPath, title, err := downloadWithYtDLP(ctx, req.VideoURL, cachedPath, cfg, func(pct float64, stageLabel, detail string) {
				onProgress(pct, stageLabel, detail)
			})
			if err != nil {
				return nil, err
			}
			if videoTitle == "" {
				videoTitle = title
			}
			onProgress(17.8, "Validação de Codec", "Verificando compatibilidade de codecs H.264/AAC...")
			compatPath, err := EnsureCompatibleCodecs(ctx, dlPath, cachedPath, onProgress)
			if err != nil {
				return nil, fmt.Errorf("falha ao validar/transcodificar codecs do vídeo baixado: %w", err)
			}
			videoPath = compatPath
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

	// 2. Extração de Áudio WAV 16kHz Mono PCM 16-bit com telemetria -progress pipe:1
	onProgress(19.0, "Extração Acústica WAV", "Extraindo faixa de áudio PCM 16kHz mono via FFmpeg...")
	wavPath := filepath.Join(st.CacheDir, fmt.Sprintf("cached_%s_16k.wav", videoHash))
	if !fileExists(wavPath) {
		if err := extractWAVWithProgress(ctx, videoPath, wavPath, durSec, func(wavPct float64) {
			mapped := 19.0 + (wavPct/100.0)*5.0
			onProgress(math.Round(mapped*10)/10, "Extração Acústica WAV", fmt.Sprintf("Extraindo áudio PCM 16kHz (%.0f%%)...", wavPct))
		}); err != nil {
			return nil, err
		}
	}

	// 3. Cálculo em Go puro do AudioEnergyMap (PCM 16-bit)
	onProgress(25.0, "Análise de Energia RMS", "Calculando mapa de energia acústica RMS em Go puro...")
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
		IsLive:      false,
		EnergyMap:   energyMap,
	}, nil
}

func extractWAVWithProgress(ctx context.Context, videoPath, wavPath string, totalDurSec float64, onPct func(float64)) error {
	cmd := exec.CommandContext(ctx, "ffmpeg",
		"-y",
		"-i", videoPath,
		"-vn",
		"-acodec", "pcm_s16le",
		"-ar", "16000",
		"-ac", "1",
		"-progress", "pipe:1",
		"-nostats",
		wavPath,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderrBuf strings.Builder
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return err
	}

	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "out_time_us=") {
			rawUs := strings.TrimPrefix(line, "out_time_us=")
			if us, err := strconv.ParseFloat(rawUs, 64); err == nil && totalDurSec > 0 {
				sec := us / 1_000_000.0
				pct := math.Min(99.0, math.Max(1.0, (sec/totalDurSec)*100.0))
				if onPct != nil {
					onPct(pct)
				}
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("falha ao extrair WAV 16kHz: %v (%s)", err, stderrBuf.String())
	}
	return nil
}


func downloadWithYtDLP(ctx context.Context, videoURL, targetPath string, cfg models.SystemConfig, onPhase func(pct float64, stage, msg string)) (string, string, error) {
	fragments := cfg.Ingest.ConcurrentFragments
	if fragments <= 0 || fragments > 32 {
		fragments = 8
	}

	formatExpr := "bestvideo[ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best"
	if strings.Contains(cfg.Ingest.MaxResolution, "720") {
		formatExpr = "bestvideo[height<=720][ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<=720]+bestaudio/best[height<=720]/best"
	}
	args := []string{
		"--no-playlist",
		"--concurrent-fragments", strconv.Itoa(fragments),
		"-f", formatExpr,
		"--merge-output-format", "mp4",
		"--newline",
		"-o", targetPath,
	}
	if cfg.YoutubeCookiesPath != nil && *cfg.YoutubeCookiesPath != "" && fileExists(*cfg.YoutubeCookiesPath) {
		args = append(args, "--cookies", *cfg.YoutubeCookiesPath)
	}
	args = append(args, videoURL)

	cmd := exec.CommandContext(ctx, "yt-dlp", args...)
	prepareCmdGroup(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", "", err
	}
	var stderrBuf strings.Builder
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return "", "", fmt.Errorf("yt-dlp não disponível: %w", err)
	}

	streamCount := 0
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "[download] Destination:") {
			streamCount++
		}
		if strings.Contains(line, "[Merger]") || strings.Contains(line, "Merging formats") || strings.Contains(line, "[Fixup") {
			if onPhase != nil {
				onPhase(17.5, "Remux MP4 (FFmpeg)", "Unificando faixas de vídeo e áudio em container MP4...")
			}
			continue
		}
		if matches := pctRegex.FindStringSubmatch(line); len(matches) == 2 {
			if p, err := strconv.ParseFloat(matches[1], 64); err == nil && onPhase != nil {
				if streamCount <= 1 {
					// Faixa 1 (Vídeo): 4% -> 12.5%
					mapped := 4.0 + (p/100.0)*8.5
					onPhase(math.Round(mapped*10)/10, "Download Vídeo (1/2)", fmt.Sprintf("Baixando faixa de vídeo (%.0f%%)...", p))
				} else {
					// Faixa 2 (Áudio): 12.5% -> 17.0%
					mapped := 12.5 + (p/100.0)*4.5
					onPhase(math.Round(mapped*10)/10, "Download Áudio (2/2)", fmt.Sprintf("Baixando faixa de áudio (%.0f%%)...", p))
				}
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		return "", "", fmt.Errorf("erro no download yt-dlp: %v (%s)", err, stderrBuf.String())
	}
	return targetPath, "VOD (" + filepath.Base(targetPath) + ")", nil
}

// CodecInfo contém os nomes canônicos de codecs identificados pelo ffprobe.
type CodecInfo struct {
	VideoCodec string
	AudioCodec string
}

// ProbeCodecs inspeciona os streams de mídia usando ffprobe com saída JSON estruturada.
func ProbeCodecs(ctx context.Context, filePath string) (CodecInfo, error) {
	cmd := exec.CommandContext(ctx, "ffprobe",
		"-v", "error",
		"-show_entries", "stream=codec_type,codec_name",
		"-of", "json",
		filePath,
	)
	prepareCmdGroup(cmd)
	out, err := cmd.Output()
	if err != nil {
		return CodecInfo{}, fmt.Errorf("ffprobe falhou para %s: %w", filePath, err)
	}

	var parsed struct {
		Streams []struct {
			CodecType string `json:"codec_type"`
			CodecName string `json:"codec_name"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		return CodecInfo{}, fmt.Errorf("falha ao interpretar metadados de codecs do ffprobe: %w", err)
	}

	var info CodecInfo
	for _, s := range parsed.Streams {
		if strings.EqualFold(s.CodecType, "video") && info.VideoCodec == "" {
			info.VideoCodec = strings.ToLower(strings.TrimSpace(s.CodecName))
		}
		if strings.EqualFold(s.CodecType, "audio") && info.AudioCodec == "" {
			info.AudioCodec = strings.ToLower(strings.TrimSpace(s.CodecName))
		}
	}
	return info, nil
}

// IsCompatibleCodec verifica se o container é MP4 e se os codecs são compatíveis com a web (H.264 + AAC).
func IsCompatibleCodec(videoCodec, audioCodec, ext string) bool {
	extClean := strings.ToLower(strings.TrimSpace(ext))
	if extClean != ".mp4" {
		return false
	}
	v := strings.ToLower(strings.TrimSpace(videoCodec))
	a := strings.ToLower(strings.TrimSpace(audioCodec))
	return v == "h264" && (a == "aac" || a == "")
}

// EnsureCompatibleCodecs verifica os codecs de vídeo (h264) e áudio (aac) via ffprobe.
// Caso incompatível (ex: VP9, AV1, Opus, MKV, WebM), transcodifica via FFmpeg usando libx264
// (preset ultrafast, crf 22) e aac (192k) com a flag -movflags +faststart para compatibilidade web.
func EnsureCompatibleCodecs(ctx context.Context, inputPath, targetPath string, onProgress func(pct float64, stage, msg string)) (string, error) {
	if !fileExists(inputPath) {
		return "", fmt.Errorf("arquivo de mídia não encontrado: %s", inputPath)
	}

	ext := strings.ToLower(filepath.Ext(inputPath))
	codecs, err := ProbeCodecs(ctx, inputPath)
	if err != nil {
		return "", fmt.Errorf("falha ao inspecionar codecs com ffprobe: %w", err)
	}

	if IsCompatibleCodec(codecs.VideoCodec, codecs.AudioCodec, ext) {
		if targetPath != "" && filepath.Clean(inputPath) != filepath.Clean(targetPath) && fileExists(targetPath) {
			targetCodecs, errT := ProbeCodecs(ctx, targetPath)
			if errT == nil && IsCompatibleCodec(targetCodecs.VideoCodec, targetCodecs.AudioCodec, filepath.Ext(targetPath)) {
				return targetPath, nil
			}
		}
		return inputPath, nil
	}

	if targetPath != "" && filepath.Clean(inputPath) != filepath.Clean(targetPath) && fileExists(targetPath) {
		targetCodecs, errT := ProbeCodecs(ctx, targetPath)
		if errT == nil && IsCompatibleCodec(targetCodecs.VideoCodec, targetCodecs.AudioCodec, filepath.Ext(targetPath)) {
			return targetPath, nil
		}
	}

	videoNeedsTranscode := !strings.EqualFold(codecs.VideoCodec, "h264")
	audioNeedsTranscode := !strings.EqualFold(codecs.AudioCodec, "aac") && codecs.AudioCodec != ""

	if !videoNeedsTranscode && !audioNeedsTranscode && ext == ".mp4" {
		return inputPath, nil
	}

	destPath := targetPath
	if destPath == "" {
		destPath = inputPath + ".compat.mp4"
	}

	isSamePath := filepath.Clean(inputPath) == filepath.Clean(destPath)
	tmpOutput := destPath
	if isSamePath {
		tmpOutput = filepath.Join(filepath.Dir(destPath), fmt.Sprintf(".tmp_trans_%d_%s", time.Now().UnixNano(), filepath.Base(destPath)))
	}
	defer func() {
		if isSamePath && fileExists(tmpOutput) {
			_ = os.Remove(tmpOutput)
		}
	}()

	if onProgress != nil {
		onProgress(11.0, "Transcodificação Compatível", fmt.Sprintf("Normalizando codecs (%s/%s -> h264/aac) com faststart...", firstNonEmpty(codecs.VideoCodec, "desconhecido"), firstNonEmpty(codecs.AudioCodec, "desconhecido")))
	}

	args := []string{
		"-y",
		"-i", inputPath,
	}

	if videoNeedsTranscode {
		args = append(args, "-c:v", "libx264", "-preset", "ultrafast", "-crf", "22", "-pix_fmt", "yuv420p")
	} else {
		// Se o fluxo de vídeo já for H.264, copia os pacotes diretamente em alta velocidade sem re-encode
		args = append(args, "-c:v", "copy")
	}

	if audioNeedsTranscode {
		// Transcodifica apenas a faixa de áudio incompatível para AAC
		args = append(args, "-c:a", "aac", "-b:a", "192k")
	} else if codecs.AudioCodec != "" {
		args = append(args, "-c:a", "copy")
	}

	args = append(args, "-movflags", "+faststart", tmpOutput)

	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	prepareCmdGroup(cmd)
	out, errTrans := cmd.CombinedOutput()
	if errTrans != nil {
		return "", fmt.Errorf("falha ao transcodificar para H.264/AAC: %v (%s)", errTrans, string(out))
	}

	if isSamePath {
		_ = os.Remove(destPath)
		if err := os.Rename(tmpOutput, destPath); err != nil {
			return "", fmt.Errorf("falha ao renomear arquivo transcodificado: %w", err)
		}
	}

	return destPath, nil
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
