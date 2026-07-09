# Deployment Guide

## Tencent Cloud Server Setup

### 1. Install Docker on your Tencent Cloud server

```bash
# Ubuntu/Debian
curl -fsSL https://get.docker.com | sh
sudo systemctl enable docker
sudo systemctl start docker

# Install docker compose plugin
sudo apt-get install -y docker-compose-plugin
```

### 2. Open port 5000 in Tencent Cloud Security Group

In the Tencent Cloud Console:
- Go to **CVM → Security Groups**
- Add an **Inbound Rule**: TCP port **5000**, source `0.0.0.0/0`

### 3. Set up GitHub Secrets

In your GitHub repo: **Settings → Secrets and variables → Actions**

#### Required secrets

| Secret | Value | Description |
|---|---|---|
| `MASSIVE_API_KEY` | `0rp377jpwcq9crlj4ddCkoTebxEM1RNE` | Your Massive API key |
| `API_BASE` | `https://api.massive.com` | REST API base URL |
| `MASSIVE_WS_URL` | `wss://delayed.massive.com/stocks` | Websocket URL (use `wss://socket.massive.com/stocks` for real-time plan) |

#### Server / deployment secrets

| Secret | Value | Description |
|---|---|---|
| `TENCENT_REGISTRY` | `ccr.ccs.tencentyun.com/mynamespace` | Tencent Container Registry URL |
| `TENCENT_REGISTRY_USER` | `your-registry-username` | Registry username |
| `TENCENT_REGISTRY_PASS` | `your-registry-password` | Registry password |
| `SERVER_HOST` | `123.45.67.89` | Your Tencent Cloud server IP |
| `SSH_USERNAME` | `ubuntu` | SSH user |
| `SSH_PRIVATE_KEY` | *(full private key file contents)* | SSH private key for deployment |

### 4. Push to main branch

The GitHub Action will automatically:
1. Build the Docker image
2. Push to Tencent Container Registry
3. SSH into your server
4. Pull the new image and restart the container

### 5. Access your dashboard

```
http://YOUR_SERVER_IP:5000
```

### 6. Data persistence

The deploy workflow mounts a volume at `/opt/stock-tracker/data` on the server so history data survives container restarts. Create this directory on the server first:

```bash
sudo mkdir -p /opt/stock-tracker/data
```

## How environment variables work

The app reads environment variables via `python-dotenv` (local `.env` file) **and** Docker `-e` flags. In production:

- **`.env` is NOT copied into the Docker image** (it's in `.dockerignore`)
- Environment variables are injected at **container runtime** via `docker run -e`
- The GitHub Actions workflow passes secrets from GitHub → `docker run -e`

```
GitHub Secrets
     │
     ▼ (GitHub Actions)
docker run -e MASSIVE_API_KEY=xxx -e API_BASE=xxx -e MASSIVE_WS_URL=xxx ...
     │
     ▼ (Container)
app.py reads via os.getenv("MASSIVE_API_KEY")
```

### Variable reference

| Variable | Required | Default | Notes |
|---|---|---|---|
| `MASSIVE_API_KEY` | ✅ Yes | — | Your Massive/Polygon API key |
| `API_BASE` | No | `https://api.massive.com` | REST API base URL |
| `MASSIVE_WS_URL` | No | `wss://delayed.massive.com/stocks` | Websocket URL |
| `REFRESH_INTERVAL` | No | `15` | Trend record interval (seconds) |
| `LIVE_POLL_INTERVAL` | No | `1` | REST poll interval when WS is down |
| `PERSIST_INTERVAL` | No | `1800` | History save interval (seconds) |
| `LIVE_BUFFER_SECONDS` | No | `300` | Rolling buffer length (5 min) |

## Optional: Nginx Reverse Proxy with HTTPS

For production, put Nginx in front with SSL:

```nginx
server {
    listen 80;
    server_name your-domain.com;

    location / {
        proxy_pass http://127.0.0.1:5000;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }
}
```

Then add SSL with certbot:
```bash
sudo apt install certbot python3-certbot-nginx
sudo certbot --nginx -d your-domain.com
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `MASSIVE_API_KEY is required` | Set `MASSIVE_API_KEY` in GitHub Secrets or `.env` |
| Websocket "not authorized" | Your API key only has delayed access — use `wss://delayed.massive.com/stocks` |
| Websocket connected but no data | Check `/api/health` → `live_ws.agg_bars_total` should be increasing |
| Prices not updating | Check logs for `[fetch cycle] WS healthy` or `REST poll updated=...` |
| Container won't start | `docker logs stock-dashboard` on the server |
| Page loads but no data | Market may be closed (weekends/holidays). Check `/api/health` |

## Verify deployment health

```bash
# Check container is running
docker ps | grep stock-dashboard

# Check health endpoint
curl http://localhost:5000/api/health | python -m json.tool

# Check logs for websocket status
docker logs stock-dashboard 2>&1 | grep "\[live-ws\]"

# Verify websocket data delivery
curl http://localhost:5000/api/health | python -c "import json,sys; d=json.load(sys.stdin); print('WS aggs:', d['live_ws']['agg_bars_total'])"
```

---

### CI/CD Pipeline

```
git push origin main
       │
       ▼
GitHub Actions
       │
       ├─▶ Build Docker image
       ├─▶ docker push → Tencent Container Registry
       └─▶ SSH deploy → docker run with env vars from GitHub Secrets