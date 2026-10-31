package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/pedro/go-niceclip-ingest/internal/ingest"
	"github.com/pedro/go-niceclip-pkg/broker"
	"github.com/pedro/go-niceclip-pkg/models"
	"github.com/pedro/go-niceclip-pkg/store"
)

func main() {
	st := store.NewStore(os.Getenv("DATA_DIR"))
	br := broker.NewBroker(os.Getenv("REDIS_ADDR"))

	log.Printf("📥 go-niceclip-ingest v4.0 ouvindo fila Redis %s (DataDir: %s)", broker.QueueIngest, st.DataDir)

	for {
		qm, err := br.Pop(broker.QueueIngest, 5)
		if err != nil || qm == nil {
			continue
		}
		jobID := qm.JobID
		log.Printf("[ingest] Processando job %s...", jobID)

		var req models.JobProcessRequest
		if reqRaw, ok := qm.Payload["request_data"]; ok {
			b, _ := json.Marshal(reqRaw)
			_ = json.Unmarshal(b, &req)
		}
		hostURL, _ := qm.Payload["host_url"].(string)
		if hostURL == "" {
			hostURL = "http://localhost:8000"
		}

		res, err := ingest.RunIngestPipeline(st, req, func(pct float64, stage, msg string) {
			ev := models.NewProgressEvent(jobID, models.StatusDownloading, pct, stage, msg)
			st.UpdateJobProgress(ev)
			br.PublishProgress(ev)
		})

		if err != nil {
			log.Printf("[ingest] Erro no job %s: %v", jobID, err)
			errMsg := err.Error()
			if job, ok := st.GetJob(jobID); ok {
				job.Status = models.StatusFailed
				job.Stage = "Erro na Ingestão"
				job.Message = errMsg
				job.Error = &errMsg
				job.UpdatedAt = float64(time.Now().Unix())
				st.UpsertJob(*job)
			}
			br.PublishProgress(models.NewProgressEvent(jobID, models.StatusFailed, 0, "Erro na Ingestão", errMsg))
			continue
		}

		// Atualiza registro completo no PostgreSQL com os artefatos de ingestão (AudioEnergyMap JSONB, WAV e Vídeo)
		job, ok := st.GetJob(jobID)
		if !ok {
			now := float64(time.Now().Unix())
			job = &models.JobEntry{
				JobID:     jobID,
				CreatedAt: now,
				Clips:     []models.ClipData{},
			}
		}
		dur := res.DurationSec
		job.Status = models.StatusTranscribing
		job.Progress = 28.0
		job.Stage = "Ingestão Concluída"
		job.Message = "Áudio WAV 16kHz e Mapa Acústico RMS salvos no PostgreSQL! Encaminhando para py-niceclip-ai..."
		job.VideoTitle = res.VideoTitle
		job.VideoDuration = &dur
		job.VideoPath = res.VideoPath
		job.WavPath = res.WavPath
		job.VideoHash = res.VideoHash
		job.RawVideoURL = fmt.Sprintf("%s/media/%s", hostURL, filepath.Base(res.VideoPath))
		job.AudioEnergy = res.EnergyMap
		job.RequestConfig = &req
		job.UpdatedAt = float64(time.Now().Unix())
		st.UpsertJob(*job)

		br.PublishProgress(models.NewProgressEvent(jobID, models.StatusTranscribing, 28.0, "Fila Neural AI", "Encaminhado para py-niceclip-ai (Faster-Whisper + OpenCV)..."))

		// Encaminha para a fila niceclip:queue:ai
		br.Enqueue(broker.QueueAI, jobID, map[string]interface{}{
			"job_id":       jobID,
			"video_path":   res.VideoPath,
			"wav_path":     res.WavPath,
			"video_hash":   res.VideoHash,
			"host_url":     hostURL,
			"request_data": req,
		})
	}
}

