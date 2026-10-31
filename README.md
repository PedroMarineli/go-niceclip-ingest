# go-niceclip-ingest 📥

Worker em Go de **Ingestão de Mídia (`yt-dlp` com Cache SHA-256), Extração WAV 16kHz Mono e Cálculo de Energia Acústica RMS (PCM 16-bit)**.

## Fluxo
1. Consome `niceclip:queue:ingest`.
2. Baixa o vídeo com cache SHA-256 na tabela `downloads_cache` do PostgreSQL (ou resolve arquivo local).
3. Extrai faixa de áudio `.wav` 16kHz PCM 16-bit mono via FFmpeg.
4. Calcula o `AudioEnergyMap` em Go puro e persiste na coluna JSONB `audio_energy_map` da tabela `jobs` no PostgreSQL.
5. Encaminha o job para `niceclip:queue:ai`.

