# PigeonPod Cloud (Para Pocket Casts, Apple Podcasts, Podcast Addict e qualquer app)

Versão servidor do **PigeonPod** com links públicos `https://` permanentes para funcionar 24h/dia no **Pocket Casts** e em qualquer app de podcast.

## Deploy Grátis em 2 minutos (Render.com)

1. Cria um repositório no **GitHub** e sobe a pasta `cloud/` (`app.py`, `Dockerfile`, `requirements.txt`, `render.yaml`).
2. Acede a [render.com](https://render.com) → **New +** → **Web Service** → liga ao teu repositório GitHub.
3. Escolhe **Docker** e plano **Free** → **Deploy**.
4. O Render gera um link fixo `https://pigeonpod-cloud-xxxx.onrender.com`.
5. Abre esse link no telemóvel (podes adicionar ao ecrã inicial como app PWA), adiciona os canais/playlists do YouTube e toca em **🔴 Pocket Casts** ou **📋 Copiar RSS**!

## Deploy com Docker (VPS / Casa)

```bash
docker compose up -d
```

Fica disponível na porta `8000`.
