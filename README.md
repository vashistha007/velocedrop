# VeloceDrop — High-Speed P2P File Sharing (Spring Boot + React WebRTC)

## Features
- **Direct P2P Transfer (6-Lane Parallel WebRTC DataChannels):** Unlimited file size with zero server storage.
- **OPFS Direct-to-Disk Streaming:** Prevents browser/Android RAM crashes on large files (2 GB+).
- **Ephemeral One-Time Links:** Room-based WebRTC handshake via Spring Boot WebSocket signaling server.
- **Cloud-Ready:** Includes `Dockerfile` for Render deployment and `VITE_SIGNALING_URL` support for Vercel.

## Quick Deploy
1. **Backend (Render):**
   - Root Directory: `Filesharer`
   - Runtime: `Docker`
   - Live WSS endpoint: `wss://<your-render-app>.onrender.com/signal`
2. **Frontend (Vercel):**
   - Root Directory: `frontend`
   - Environment Variable: `VITE_SIGNALING_URL=wss://<your-render-app>.onrender.com/signal`
