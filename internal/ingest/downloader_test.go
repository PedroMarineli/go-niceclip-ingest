package ingest

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pedro/go-niceclip-pkg/models"
	"github.com/pedro/go-niceclip-pkg/store"
)

func TestIsCompatibleCodec(t *testing.T) {
	tests := []struct {
		name       string
		videoCodec string
		audioCodec string
		ext        string
		want       bool
	}{
		{
			name:       "Standard H264 AAC MP4",
			videoCodec: "h264",
			audioCodec: "aac",
			ext:        ".mp4",
			want:       true,
		},
		{
			name:       "Uppercase H264 AAC MP4",
			videoCodec: "H264",
			audioCodec: "AAC",
			ext:        ".MP4",
			want:       true,
		},
		{
			name:       "H264 MP4 without audio track",
			videoCodec: "h264",
			audioCodec: "",
			ext:        ".mp4",
			want:       true,
		},
		{
			name:       "VP9 Opus MP4 (Incompatible)",
			videoCodec: "vp9",
			audioCodec: "opus",
			ext:        ".mp4",
			want:       false,
		},
		{
			name:       "AV1 AAC MP4 (Incompatible video)",
			videoCodec: "av1",
			audioCodec: "aac",
			ext:        ".mp4",
			want:       false,
		},
		{
			name:       "AV01 Opus MP4 (Incompatible)",
			videoCodec: "av01",
			audioCodec: "opus",
			ext:        ".mp4",
			want:       false,
		},
		{
			name:       "H264 Opus MP4 (Incompatible audio)",
			videoCodec: "h264",
			audioCodec: "opus",
			ext:        ".mp4",
			want:       false,
		},
		{
			name:       "H264 Vorbis MP4 (Incompatible audio)",
			videoCodec: "h264",
			audioCodec: "vorbis",
			ext:        ".mp4",
			want:       false,
		},
		{
			name:       "H264 AAC WebM (Incompatible container)",
			videoCodec: "h264",
			audioCodec: "aac",
			ext:        ".webm",
			want:       false,
		},
		{
			name:       "H264 AAC MKV (Incompatible container)",
			videoCodec: "h264",
			audioCodec: "aac",
			ext:        ".mkv",
			want:       false,
		},
		{
			name:       "HEVC AAC MP4 (Incompatible video)",
			videoCodec: "hevc",
			audioCodec: "aac",
			ext:        ".mp4",
			want:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsCompatibleCodec(tt.videoCodec, tt.audioCodec, tt.ext)
			if got != tt.want {
				t.Errorf("IsCompatibleCodec(%q, %q, %q) = %v; want %v",
					tt.videoCodec, tt.audioCodec, tt.ext, got, tt.want)
			}
		})
	}
}

func TestEnsureCompatibleCodecs_MissingFile(t *testing.T) {
	ctx := context.Background()
	_, err := EnsureCompatibleCodecs(ctx, "non_existent_file.mp4", "", nil)
	if err == nil {
		t.Fatal("esperava erro para arquivo inexistente, obteve nil")
	}
	if !strings.Contains(err.Error(), "não encontrado") && !strings.Contains(err.Error(), "não existe") {
		t.Errorf("mensagem de erro inesperada: %v", err)
	}
}

func TestRunIngestPipeline_RejectsLiveStream(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	st := &store.Store{
		DataDir:  tmpDir,
		MediaDir: filepath.Join(tmpDir, "media"),
		CacheDir: filepath.Join(tmpDir, "cache"),
		Config:   models.DefaultSystemConfig(),
	}

	req := models.JobProcessRequest{
		VideoURL:     "https://www.youtube.com/watch?v=live12345",
		IsLiveStream: true,
	}

	res, err := RunIngestPipeline(ctx, st, req, func(pct float64, stage, msg string) {})
	if err == nil {
		t.Fatal("esperava erro ao rejeitar live stream ativa, obteve nil")
	}
	if res != nil {
		t.Fatalf("esperava resultado nulo para live stream rejeitada, obteve %+v", res)
	}

	expectedSub := "transmissões ao vivo ativas não são suportadas"
	if !strings.Contains(err.Error(), expectedSub) {
		t.Errorf("mensagem de rejeição esperava conter %q, obteve %q", expectedSub, err.Error())
	}
}

func TestRunIngestPipeline_RejectsEmptySource(t *testing.T) {
	ctx := context.Background()
	st := &store.Store{
		Config: models.DefaultSystemConfig(),
	}

	req := models.JobProcessRequest{}
	_, err := RunIngestPipeline(ctx, st, req, func(pct float64, stage, msg string) {})
	if err == nil {
		t.Fatal("esperava erro para requisição sem fonte de vídeo, obteve nil")
	}
	if !strings.Contains(err.Error(), "nenhuma fonte de vídeo") {
		t.Errorf("mensagem inesperada: %v", err)
	}
}

func TestEnsureCompatibleCodecs_RealFFmpegTranscode(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg não disponível no ambiente de teste, pulando teste de transcodificação real")
	}
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe não disponível no ambiente de teste, pulando teste de transcodificação real")
	}

	ctx := context.Background()
	tmpDir := t.TempDir()

	// Gera um vídeo sintético WebM com VP9 e Opus (incompatíveis com navegador para MP4 direto)
	inputWebM := filepath.Join(tmpDir, "sample_vp9.webm")
	genCmd := exec.CommandContext(ctx, "ffmpeg",
		"-y",
		"-f", "lavfi", "-i", "testsrc=duration=1:size=320x240:rate=10",
		"-f", "lavfi", "-i", "sine=frequency=1000:duration=1",
		"-c:v", "vp9",
		"-c:a", "libopus",
		inputWebM,
	)
	if out, err := genCmd.CombinedOutput(); err != nil {
		t.Fatalf("falha ao gerar arquivo de teste WebM/VP9 via ffmpeg: %v (%s)", err, string(out))
	}

	targetMP4 := filepath.Join(tmpDir, "sample_normalized.mp4")
	var stagesSeen []string
	resultPath, err := EnsureCompatibleCodecs(ctx, inputWebM, targetMP4, func(pct float64, stage, msg string) {
		stagesSeen = append(stagesSeen, stage)
	})
	if err != nil {
		t.Fatalf("EnsureCompatibleCodecs falhou: %v", err)
	}

	if resultPath != targetMP4 {
		t.Errorf("caminho de resultado esperado %q, obteve %q", targetMP4, resultPath)
	}

	// Inspeciona os codecs do arquivo resultante via ProbeCodecs
	codecs, err := ProbeCodecs(ctx, resultPath)
	if err != nil {
		t.Fatalf("ProbeCodecs falhou no arquivo transcodificado: %v", err)
	}

	if codecs.VideoCodec != "h264" {
		t.Errorf("esperava codec de vídeo h264, obteve %q", codecs.VideoCodec)
	}
	if codecs.AudioCodec != "aac" {
		t.Errorf("esperava codec de áudio aac, obteve %q", codecs.AudioCodec)
	}
}
