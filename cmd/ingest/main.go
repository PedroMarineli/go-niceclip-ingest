package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/pedro/go-niceclip-ingest/internal/ingest"
	"github.com/pedro/go-niceclip-pkg/broker"
	"github.com/pedro/go-niceclip-pkg/models"
	"github.com/pedro/go-niceclip-pkg/store"
)

type activeJobCancel struct {
	mu      sync.Mutex
	cancels map[string]context.CancelFunc
	actions map[string]string
}

func main() {
	st := store.NewStore(os.Getenv("DATA_DIR"))
	br := broker.NewBroker(os.Getenv("REDIS_ADDR"))
	br.StartHeartbeat("ingest")

	ctrl := &activeJobCancel{
		cancels: make(map[string]context.CancelFunc),
		actions: make(map[string]string),
	}

	br.SubscribeCancel(func(jobID, action string) {
		ctrl.mu.Lock()
		ctrl.actions[jobID] = action
		if fn, ok := ctrl.cancels[jobID]; ok {
			log.Printf("[ingest] Sinal '%s' recebido para job %s — interrompendo processo atual...", action, jobID)
			fn()
		}
		ctrl.mu.Unlock()
	})

	log.Printf("📥 go-niceclip-ingest v4.1 ouvindo fila Redis %s (DataDir: %s)", broker.QueueIngest, st.DataDir)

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

		ctx, cancel := context.WithCancel(context.Background())
		ctrl.mu.Lock()
		ctrl.cancels[jobID] = cancel
		delete(ctrl.actions, jobID)
		ctrl.mu.Unlock()

		res, err := ingest.RunIngestPipeline(ctx, st, req, func(pct float64, stage, msg string) {
			ctrl.mu.Lock()
			act := ctrl.actions[jobID]
			ctrl.mu.Unlock()
			if ctx.Err() != nil || act == "cancel" || br.GetLiveStopAction(jobID) == "cancel" {
				return
			}
			ev := models.NewProgressEvent(jobID, models.StatusDownloading, pct, stage, msg)
			st.UpdateJobProgress(ev)
			br.PublishProgress(ev)
		})

		ctrl.mu.Lock()
		action := ctrl.actions[jobID]
		delete(ctrl.cancels, jobID)
		ctrl.mu.Unlock()
		cancel()

		if action == "cancel" || br.GetLiveStopAction(jobID) == "cancel" {
			cancelMsg := "Processamento cancelado pelo usuário."
			if job, ok := st.GetJob(jobID); ok {
				job.Status = models.StatusFailed
				job.Stage = "Cancelado"
				job.Message = cancelMsg
				job.Error = &cancelMsg
				job.UpdatedAt = float64(time.Now().Unix())
				st.UpsertJob(*job)
			}
			br.PublishProgress(models.NewProgressEvent(jobID, models.StatusFailed, 0, "Cancelado", cancelMsg))
			continue
		}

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


		// MODO VOD PADRÃO: Atualiza registro completo no PostgreSQL com AudioEnergyMap JSONB, WAV e Vídeo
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

