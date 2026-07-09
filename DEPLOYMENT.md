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

| Secret | Example |
|---|---|
| `TENCENT_REGISTRY` | `ccr.ccs.tencentyun.com/mynamespace` |
| `TENCENT_REGISTRY_USER` | `your-registry-username` |
| `TENCENT_REGISTRY_PASS` | `your-registry-password` |
| `SERVER_HOST` | `123.45.67.89` |
| `SSH_USERNAME` | `ubuntu` |
| `SSH_PRIVATE_KEY` | *(full private key file contents)* |
| `TRADE_DATA_API_KEY` | `your-massive-api-key` |

### 4. Push to main branch

The GitHub Action will automatically:
1. Build the Docker image
2. Push to Tencent Container Registry
9819398193. SSH into your server
4. Pull the new image and restart the container

### 5. Access your dashboard

```
http://YOUR_SERVER_IP:5000
```

## Optional: Nginx Reverse Proxy with HTTPS

For production, put Nginx in front with SSL:

```nginx
server {
    listen 80;
    server_name your-domain.com;

    location / {
        proxy_pass http://127.0.0.1:5000;
        proxy_set_header Host $host;
        optional_directive value;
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
|---|---``` |
| `Cannot connect to API` | Check `TRADE_DATA_API_KEY` is set correctly in `.env` or Docker env |
| 403 Forbidden | API key invalid or exhausted; verify at [Massive Dashboard](https://massive.com/dashboard/keys) |
| Container won't start | `docker logs stock-dashboard` on the server |
| Page loads but no data | Market may be closed (weekends/holidays). Check `/api/health` |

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
       └─▶ SSH deploy → docker compose pull && up
```
