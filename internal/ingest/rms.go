// Package ingest implementa o download via yt-dlp com cache SHA-256 no PostgreSQL,
// extração de áudio WAV 16kHz mono e cálculo em Go puro do AudioEnergyMap (PCM 16-bit).
package ingest

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/pedro/go-niceclip-pkg/models"
)

// ComputeWAVAudioEnergy lê um arquivo WAV PCM 16-bit mono 16kHz diretamente em Go puro
// e calcula a energia acústica RMS normalizada (0.0 a 1.0) em janelas de windowSec segundos.
func ComputeWAVAudioEnergy(wavPath string, windowSec float64) (*models.AudioEnergyMap, error) {
	if windowSec <= 0 {
		windowSec = 0.5
	}
	f, err := os.Open(wavPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	// Lê cabeçalho RIFF/WAVE (44 bytes padrão ou busca o chunk 'data')
	header := make([]byte, 44)
	if _, err := io.ReadFull(f, header); err != nil {
		return nil, fmt.Errorf("arquivo WAV muito curto: %w", err)
	}
	sampleRate := int(binary.LittleEndian.Uint32(header[24:28]))
	if sampleRate <= 0 || sampleRate > 192000 {
		sampleRate = 16000
	}

	samplesPerWindow := int(math.Round(float64(sampleRate) * windowSec))
	if samplesPerWindow <= 0 {
		samplesPerWindow = 8000
	}
	bytesPerWindow := samplesPerWindow * 2 // 16-bit signed PCM = 2 bytes por amostra

	buf := make([]byte, bytesPerWindow)
	var rawRMS []float64
	var maxRMS float64

	for {
		n, err := io.ReadFull(f, buf)
		if n >= 2 {
			numSamples := n / 2
			var sumSq float64
			for i := 0; i < numSamples; i++ {
				sample := int16(binary.LittleEndian.Uint16(buf[i*2 : i*2+2]))
				norm := float64(sample) / 32768.0
				sumSq += norm * norm
			}
			rms := math.Sqrt(sumSq / float64(numSamples))
			rawRMS = append(rawRMS, rms)
			if rms > maxRMS {
				maxRMS = rms
			}
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	points := make([]models.AudioEnergyPoint, len(rawRMS))
	var sumNorm float64
	for i, r := range rawRMS {
		norm := 0.0
		if maxRMS > 1e-6 {
			norm = math.Min(1.0, math.Round((r/maxRMS)*1000)/1000)
		}
		sumNorm += norm
		points[i] = models.AudioEnergyPoint{
			Time: math.Round(float64(i)*windowSec*100) / 100,
			RMS:  norm,
		}
	}

	meanRMS := 0.0
	if len(points) > 0 {
		meanRMS = math.Round((sumNorm/float64(len(points)))*1000) / 1000
	}

	return &models.AudioEnergyMap{
		WindowSec: windowSec,
		MaxRMS:    math.Round(maxRMS*10000) / 10000,
		MeanRMS:   meanRMS,
		Points:    points,
	}, nil
}

func SaveEnergyJSON(targetPath string, m *models.AudioEnergyMap) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(targetPath, b, 0644)
}

