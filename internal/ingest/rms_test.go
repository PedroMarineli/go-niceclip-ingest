package ingest

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestComputeWAVAudioEnergy(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "test_16k.wav")
	f, err := os.Create(tmp)
	if err != nil {
		t.Fatal(err)
	}
	// Escreve cabeçalho WAV mínimo de 44 bytes (16kHz, mono, 16-bit) + 1 segundo de amostras (16000 samples)
	hdr := make([]byte, 44)
	copy(hdr[0:4], "RIFF")
	copy(hdr[8:12], "WAVE")
	binary.LittleEndian.PutUint32(hdr[24:28], 16000)
	_, _ = f.Write(hdr)

	// Primeira janela de 0.5s (8000 samples): baixa amplitude (2000)
	// Segunda janela de 0.5s (8000 samples): alta amplitude (20000 - clímax!)
	buf := make([]byte, 16000*2)
	for i := 0; i < 8000; i++ {
		val := int16(2000 * math.Sin(float64(i)*0.1))
		binary.LittleEndian.PutUint16(buf[i*2:], uint16(val))
	}
	for i := 8000; i < 16000; i++ {
		val := int16(20000 * math.Sin(float64(i)*0.1))
		binary.LittleEndian.PutUint16(buf[i*2:], uint16(val))
	}
	_, _ = f.Write(buf)
	f.Close()

	energy, err := ComputeWAVAudioEnergy(tmp, 0.5)
	if err != nil {
		t.Fatalf("erro inesperado: %v", err)
	}
	if len(energy.Points) != 2 {
		t.Fatalf("esperado 2 janelas de 0.5s, obtido %d", len(energy.Points))
	}
	if energy.Points[1].RMS <= energy.Points[0].RMS {
		t.Fatalf("esperava pico RMS na segunda janela (%.3f > %.3f)", energy.Points[1].RMS, energy.Points[0].RMS)
	}
	if energy.Points[1].RMS != 1.0 {
		t.Fatalf("esperava janela máxima normalizada em 1.0, obtido %.3f", energy.Points[1].RMS)
	}
}

func TestComputeWAVAudioEnergy_Silence(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "silence_16k.wav")
	f, err := os.Create(tmp)
	if err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, 44)
	copy(hdr[0:4], "RIFF")
	copy(hdr[8:12], "WAVE")
	binary.LittleEndian.PutUint32(hdr[24:28], 16000)
	_, _ = f.Write(hdr)

	// 1 segundo de silêncio (amostras zeradas)
	buf := make([]byte, 16000*2)
	_, _ = f.Write(buf)
	f.Close()

	energy, err := ComputeWAVAudioEnergy(tmp, 0.5)
	if err != nil {
		t.Fatalf("erro ao calcular energia de silêncio: %v", err)
	}
	if len(energy.Points) != 2 {
		t.Fatalf("esperado 2 janelas, obtido %d", len(energy.Points))
	}
	for i, pt := range energy.Points {
		if pt.RMS != 0.0 {
			t.Errorf("ponto %d RMS esperado 0.0, obteve %.3f", i, pt.RMS)
		}
	}
	if energy.MaxRMS != 0.0 {
		t.Errorf("MaxRMS esperado 0.0, obteve %.3f", energy.MaxRMS)
	}
}

func TestComputeWAVAudioEnergy_DefaultWindow(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "default_window.wav")
	f, err := os.Create(tmp)
	if err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, 44)
	copy(hdr[0:4], "RIFF")
	copy(hdr[8:12], "WAVE")
	binary.LittleEndian.PutUint32(hdr[24:28], 16000)
	_, _ = f.Write(hdr)
	buf := make([]byte, 8000*2) // 0.5s
	_, _ = f.Write(buf)
	f.Close()

	// Passando windowSec <= 0 deve adotar 0.5s padrão
	energy, err := ComputeWAVAudioEnergy(tmp, -1.0)
	if err != nil {
		t.Fatalf("erro inesperado: %v", err)
	}
	if energy.WindowSec != 0.5 {
		t.Errorf("esperava WindowSec 0.5, obteve %.2f", energy.WindowSec)
	}
	if len(energy.Points) != 1 {
		t.Errorf("esperava 1 ponto, obteve %d", len(energy.Points))
	}
}


