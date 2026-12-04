import React, { useState, useEffect, useRef } from 'react';
import {
  Zap,
  Upload,
  Copy,
  Check,
  Download,
  ShieldCheck,
  Wifi,
  AlertCircle,
  File as FileIcon,
  RefreshCw,
  HardDrive
} from 'lucide-react';

const SIGNALING_URL =
  import.meta.env.VITE_SIGNALING_URL ||
  `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.hostname}:8080/signal`;

const ICE_SERVERS = {
  iceServers: [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun2.l.google.com:19302' },
    { urls: 'stun:global.stun.twilio.com:3478' }
  ],
  iceCandidatePoolSize: 10
};

const NUM_LANES = 12; // 12 parallel unordered UDP data lanes
const CHUNK_SIZE = 256 * 1024; // 256 KB per chunk
const OPFS_FLUSH_THRESHOLD = 8 * 1024 * 1024; // 8 MB batch disk write
const HIGH_WATER_MARK = 12 * 1024 * 1024; // 12 MB per lane buffer

function formatBytes(bytes) {
  if (!bytes || bytes === 0) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return `${(bytes / Math.pow(k, i)).toFixed(2)} ${sizes[i]}`;
}

function generateRoomId() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let id = '';
  const arr = new Uint8Array(8);
  crypto.getRandomValues(arr);
  for (let i = 0; i < 8; i++) id += chars[arr[i] % chars.length];
  return id;
}

export default function App() {
  const params = new URLSearchParams(window.location.search);
  const initialRoom = params.get('room');

  const [mode] = useState(initialRoom ? 'receive' : 'send');
  const [roomId, setRoomId] = useState(initialRoom || '');
  const [selectedFile, setSelectedFile] = useState(null);
  const [incomingMeta, setIncomingMeta] = useState(null);
  const [status, setStatus] = useState('idle');
  const [statusText, setStatusText] = useState('');
  const [progress, setProgress] = useState(0);
  const [speedMbps, setSpeedMbps] = useState('0.00');
  const [copied, setCopied] = useState(false);
  const [storageMode, setStorageMode] = useState('OPFS Direct-to-Disk');
  const [downloadReadyUrl, setDownloadReadyUrl] = useState(null);

  const wsRef = useRef(null);
  const pcRef = useRef(null);
  const controlChannelRef = useRef(null);
  const channelsRef = useRef([]);
  const heartbeatRef = useRef(null);
  const statsIntervalRef = useRef(null);
  const bytesTransferredRef = useRef(0);
  const lastBytesRef = useRef(0);
  const lastTimeRef = useRef(Date.now());
  const pendingCandidatesRef = useRef([]);

  // Receiver storage refs
  const opfsFileHandleRef = useRef(null);
  const opfsWritableRef = useRef(null);
  const writeQueueRef = useRef(Promise.resolve());
  const writeBufferRef = useRef([]);
  const writeBufferBytesRef = useRef(0);
  const memoryChunksRef = useRef([]);
  const useOpfsRef = useRef(false);
  const receivedChunksCountRef = useRef(0);
  const expectedTotalChunksRef = useRef(0);
  const senderDoneRef = useRef(false);
  const finalizedRef = useRef(false);
  const fileMetaRef = useRef(null);
  const linkConsumedRef = useRef(false);

  useEffect(() => {
    if (mode === 'receive' && initialRoom) {
      connectAsReceiver(initialRoom);
    }
    return () => {
      cleanupConnections();
    };
  }, []);

  function cleanupConnections() {
    if (heartbeatRef.current) clearInterval(heartbeatRef.current);
    if (statsIntervalRef.current) clearInterval(statsIntervalRef.current);
    if (controlChannelRef.current) {
      try {
        controlChannelRef.current.close();
      } catch (_) {}
    }
    channelsRef.current.forEach((ch) => {
      try {
        ch.close();
      } catch (_) {}
    });
    if (pcRef.current) {
      try {
        pcRef.current.close();
      } catch (_) {}
    }
    if (wsRef.current) {
      try {
        wsRef.current.close();
      } catch (_) {}
    }
  }

  function startSpeedTracker(totalBytes) {
    lastBytesRef.current = 0;
    lastTimeRef.current = Date.now();
    if (statsIntervalRef.current) clearInterval(statsIntervalRef.current);

    statsIntervalRef.current = setInterval(() => {
      const now = Date.now();
      const elapsedSec = (now - lastTimeRef.current) / 1000;
      if (elapsedSec > 0) {
        const deltaBytes = bytesTransferredRef.current - lastBytesRef.current;
        const mbps = (deltaBytes * 8) / (1024 * 1024 * elapsedSec);
        setSpeedMbps(mbps.toFixed(2));
        lastBytesRef.current = bytesTransferredRef.current;
        lastTimeRef.current = now;
      }
      if (totalBytes > 0) {
        const pct = Math.min(100, Math.round((bytesTransferredRef.current / totalBytes) * 100));
        setProgress(pct);
      }
    }, 500);
  }

  function setupSignaling(activeRoomId, onOpenCallback, onMessageCallback) {
    const ws = new WebSocket(SIGNALING_URL);
    wsRef.current = ws;

    ws.onopen = () => {
      heartbeatRef.current = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'PING', roomId: activeRoomId }));
        }
      }, 25000);
      onOpenCallback(ws);
    };

    ws.onmessage = async (event) => {
      try {
        const msg = JSON.parse(event.data);
        if (msg.type === 'PONG') return;
        await onMessageCallback(msg, ws);
      } catch (err) {
        console.error('Signaling parse error:', err);
      }
    };

    ws.onerror = () => {
      setStatus('error');
      setStatusText('Signaling server unreachable. Wake up Render server and retry.');
    };
  }

  function createPeerConnection(activeRoomId, ws) {
    const pc = new RTCPeerConnection(ICE_SERVERS);
    pcRef.current = pc;

    pc.onicecandidate = (event) => {
      if (event.candidate && ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            type: 'candidate',
            roomId: activeRoomId,
            candidate: event.candidate
          })
        );
      }
    };

    pc.onconnectionstatechange = () => {
      if (pc.connectionState === 'failed' || pc.connectionState === 'disconnected') {
        if (!finalizedRef.current) {
          setStatus('error');
          setStatusText('P2P connection interrupted across NAT/firewall. Try refreshing.');
        }
      }
    };

    return pc;
  }

  async function flushPendingCandidates(pc) {
    while (pendingCandidatesRef.current.length > 0) {
      const cand = pendingCandidatesRef.current.shift();
      try {
        await pc.addIceCandidate(new RTCIceCandidate(cand));
      } catch (_) {}
    }
  }

  // ================= SENDER FLOW =================
  function handleFileSelect(e) {
    const file = e.target.files?.[0];
    if (!file) return;

    const newRoomId = generateRoomId();
    setSelectedFile(file);
    setRoomId(newRoomId);
    setStatus('waiting');
    setStatusText('Waiting for receiver to open link...');
    setProgress(0);
    bytesTransferredRef.current = 0;

    setupSignaling(
      newRoomId,
      (ws) => {
        ws.send(JSON.stringify({ type: 'join', role: 'sender', roomId: newRoomId }));
      },
      async (msg, ws) => {
        if (msg.type === 'receiver-joined') {
          if (linkConsumedRef.current) return;
          linkConsumedRef.current = true;
          setStatus('connecting');
          setStatusText(`Peer found! Establishing ${NUM_LANES}-lane encrypted WebRTC tunnel...`);

          const pc = createPeerConnection(newRoomId, ws);
          const dataChannels = [];
          let totalOpened = 0;
          const totalNeeded = NUM_LANES + 1; // 1 ordered control + 12 unordered data lanes

          const checkAllOpen = () => {
            totalOpened++;
            if (totalOpened === totalNeeded) {
              const totalChunks = Math.ceil(file.size / CHUNK_SIZE);
              controlChannelRef.current.send(
                JSON.stringify({
                  type: 'META',
                  name: file.name,
                  size: file.size,
                  mime: file.type || 'application/octet-stream',
                  totalChunks
                })
              );
              setStatus('metadata');
              setStatusText('Waiting for receiver to accept transfer...');
            }
          };

          // Ordered control channel so META, ACCEPT, and DONE never arrive out of order
          const ctrlDc = pc.createDataChannel('control', { ordered: true });
          ctrlDc.onopen = checkAllOpen;
          ctrlDc.onmessage = (ev) => {
            if (typeof ev.data === 'string') {
              const ctrl = JSON.parse(ev.data);
              if (ctrl.type === 'ACCEPT') {
                sendFileAcrossLanes(file, dataChannels);
              } else if (ctrl.type === 'RECEIVED_ACK') {
                finalizedRef.current = true;
                if (statsIntervalRef.current) clearInterval(statsIntervalRef.current);
                setProgress(100);
                setStatus('completed');
                setStatusText('Transfer complete! Link expired.');
              }
            }
          };
          controlChannelRef.current = ctrlDc;

          // 12 Unordered high-speed parallel data channels
          for (let i = 0; i < NUM_LANES; i++) {
            const dc = pc.createDataChannel(`lane-${i}`, { ordered: false });
            dc.binaryType = 'arraybuffer';
            dc.bufferedAmountLowThreshold = 2 * 1024 * 1024;
            dc.onopen = checkAllOpen;
            dataChannels.push(dc);
          }
          channelsRef.current = dataChannels;

          const offer = await pc.createOffer();
          await pc.setLocalDescription(offer);
          ws.send(JSON.stringify({ type: 'offer', roomId: newRoomId, sdp: offer }));
        } else if (msg.type === 'answer' && pcRef.current) {
          await pcRef.current.setRemoteDescription(new RTCSessionDescription(msg.sdp));
          await flushPendingCandidates(pcRef.current);
        } else if (msg.type === 'candidate' && msg.candidate) {
          if (pcRef.current && pcRef.current.remoteDescription) {
            await pcRef.current.addIceCandidate(new RTCIceCandidate(msg.candidate));
          } else {
            pendingCandidatesRef.current.push(msg.candidate);
          }
        }
      }
    );
  }

  async function sendFileAcrossLanes(file, channels) {
    setStatus('transferring');
    setStatusText(`Streaming directly P2P across ${NUM_LANES} parallel lanes...`);
    bytesTransferredRef.current = 0;
    startSpeedTracker(file.size);

    const totalChunks = Math.ceil(file.size / CHUNK_SIZE);

    const sendWorker = async (laneIndex) => {
      const dc = channels[laneIndex];
      for (let chunkIdx = laneIndex; chunkIdx < totalChunks; chunkIdx += NUM_LANES) {
        if (dc.bufferedAmount > HIGH_WATER_MARK) {
          await new Promise((resolve) => {
            const onLow = () => {
              dc.removeEventListener('bufferedamountlow', onLow);
              resolve();
            };
            dc.addEventListener('bufferedamountlow', onLow);
          });
        }

        const start = chunkIdx * CHUNK_SIZE;
        const end = Math.min(start + CHUNK_SIZE, file.size);
        const sliceBuffer = await file.slice(start, end).arrayBuffer();

        // Prepend 8-byte header: [chunkIndex (Uint32), byteLength (Uint32)]
        const packet = new ArrayBuffer(8 + sliceBuffer.byteLength);
        const headerView = new DataView(packet, 0, 8);
        headerView.setUint32(0, chunkIdx, true);
        headerView.setUint32(4, sliceBuffer.byteLength, true);
        new Uint8Array(packet, 8).set(new Uint8Array(sliceBuffer));

        dc.send(packet);
        bytesTransferredRef.current += sliceBuffer.byteLength;
      }
    };

    await Promise.all(channels.map((_, idx) => sendWorker(idx)));

    // Wait for all 12 data channel buffers to drain completely
    await Promise.all(
      channels.map(
        (dc) =>
          new Promise((resolve) => {
            const checkDrain = () => {
              if (dc.bufferedAmount === 0) resolve();
              else setTimeout(checkDrain, 50);
            };
            checkDrain();
          })
      )
    );

    controlChannelRef.current.send(JSON.stringify({ type: 'DONE' }));
    setStatusText('Waiting for receiver disk flush confirmation...');
  }

  // ================= RECEIVER FLOW =================
  function connectAsReceiver(targetRoomId) {
    setStatus('connecting');
    setStatusText('Connecting to sender via signaling server...');

    setupSignaling(
      targetRoomId,
      (ws) => {
        ws.send(JSON.stringify({ type: 'receiver-joined', roomId: targetRoomId }));
      },
      async (msg, ws) => {
        if (msg.type === 'offer') {
          const pc = createPeerConnection(targetRoomId, ws);

          pc.ondatachannel = (event) => {
            const dc = event.channel;
            dc.binaryType = 'arraybuffer';

            if (dc.label === 'control') {
              controlChannelRef.current = dc;
              dc.onmessage = async (ev) => {
                if (typeof ev.data === 'string') {
                  const ctrl = JSON.parse(ev.data);
                  if (ctrl.type === 'META') {
                    fileMetaRef.current = ctrl;
                    expectedTotalChunksRef.current = ctrl.totalChunks;
                    setIncomingMeta(ctrl);
                    setStatus('metadata');
                    setStatusText('Ready to receive file directly to device storage');
                  } else if (ctrl.type === 'DONE') {
                    senderDoneRef.current = true;
                    await checkAndFinalize();
                  }
                }
              };
            } else {
              channelsRef.current.push(dc);
              dc.onmessage = async (ev) => {
                if (ev.data instanceof ArrayBuffer) {
                  handleIncomingChunk(ev.data);
                  if (senderDoneRef.current) {
                    await checkAndFinalize();
                  }
                }
              };
            }
          };

          await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
          await flushPendingCandidates(pc);

          const answer = await pc.createAnswer();
          await pc.setLocalDescription(answer);
          ws.send(JSON.stringify({ type: 'answer', roomId: targetRoomId, sdp: answer }));
        } else if (msg.type === 'candidate' && msg.candidate) {
          if (pcRef.current && pcRef.current.remoteDescription) {
            await pcRef.current.addIceCandidate(new RTCIceCandidate(msg.candidate));
          } else {
            pendingCandidatesRef.current.push(msg.candidate);
          }
        }
      }
    );
  }

  async function acceptIncomingFile() {
    const meta = fileMetaRef.current;
    if (!meta) return;

    bytesTransferredRef.current = 0;
    receivedChunksCountRef.current = 0;
    senderDoneRef.current = false;
    finalizedRef.current = false;
    writeBufferRef.current = [];
    writeBufferBytesRef.current = 0;
    memoryChunksRef.current = new Array(meta.totalChunks);

    // Initialize Origin Private File System (OPFS) for zero-RAM-crash streaming
    try {
      if (navigator.storage && navigator.storage.getDirectory) {
        const root = await navigator.storage.getDirectory();
        const safeName = `velocedrop_${Date.now()}_${meta.name.replace(/[^a-zA-Z0-9._-]/g, '_')}`;
        const fileHandle = await root.getFileHandle(safeName, { create: true });
        const writable = await fileHandle.createWritable();
        opfsFileHandleRef.current = fileHandle;
        opfsWritableRef.current = writable;
        useOpfsRef.current = true;
        setStorageMode('OPFS Direct-to-Disk (Zero RAM Crash)');
      } else {
        useOpfsRef.current = false;
        setStorageMode('In-Memory Buffer');
      }
    } catch (err) {
      console.warn('OPFS unavailable, falling back to RAM buffer:', err);
      useOpfsRef.current = false;
      setStorageMode('In-Memory Buffer');
    }

    setStatus('transferring');
    setStatusText(`Receiving ${NUM_LANES}-lane direct P2P stream...`);
    startSpeedTracker(meta.size);

    if (controlChannelRef.current && controlChannelRef.current.readyState === 'open') {
      controlChannelRef.current.send(JSON.stringify({ type: 'ACCEPT' }));
    }
  }

  function handleIncomingChunk(packetBuffer) {
    const view = new DataView(packetBuffer, 0, 8);
    const chunkIdx = view.getUint32(0, true);
    const byteLen = view.getUint32(4, true);
    const payload = new Uint8Array(packetBuffer, 8, byteLen);

    bytesTransferredRef.current += byteLen;
    receivedChunksCountRef.current += 1;

    if (useOpfsRef.current && opfsWritableRef.current) {
      const offset = chunkIdx * CHUNK_SIZE;
      writeBufferRef.current.push({ offset, data: payload });
      writeBufferBytesRef.current += byteLen;

      if (writeBufferBytesRef.current >= OPFS_FLUSH_THRESHOLD) {
        const batch = writeBufferRef.current.splice(0, writeBufferRef.current.length);
        writeBufferBytesRef.current = 0;
        writeQueueRef.current = writeQueueRef.current.then(async () => {
          for (const item of batch) {
            await opfsWritableRef.current.write({
              type: 'write',
              position: item.offset,
              data: item.data
            });
          }
        });
      }
    } else {
      memoryChunksRef.current[chunkIdx] = payload;
    }
  }

  async function checkAndFinalize() {
    if (finalizedRef.current) return;
    if (receivedChunksCountRef.current < expectedTotalChunksRef.current) return;
    finalizedRef.current = true;
    await finalizeReceivedFile();
  }

  async function finalizeReceivedFile() {
    const meta = fileMetaRef.current;
    if (!meta) return;

    if (statsIntervalRef.current) clearInterval(statsIntervalRef.current);
    setStatusText('Finalizing file on disk...');

    let blobUrl = null;
    if (useOpfsRef.current && opfsWritableRef.current && opfsFileHandleRef.current) {
      const remaining = writeBufferRef.current.splice(0, writeBufferRef.current.length);
      writeBufferBytesRef.current = 0;

      writeQueueRef.current = writeQueueRef.current.then(async () => {
        for (const item of remaining) {
          await opfsWritableRef.current.write({
            type: 'write',
            position: item.offset,
            data: item.data
          });
        }
        await opfsWritableRef.current.close();
      });

      await writeQueueRef.current;
      const diskFile = await opfsFileHandleRef.current.getFile();
      blobUrl = URL.createObjectURL(diskFile);
    } else {
      const blob = new Blob(memoryChunksRef.current, { type: meta.mime });
      blobUrl = URL.createObjectURL(blob);
    }

    if (controlChannelRef.current && controlChannelRef.current.readyState === 'open') {
      controlChannelRef.current.send(JSON.stringify({ type: 'RECEIVED_ACK' }));
    }

    setDownloadReadyUrl(blobUrl);
    setProgress(100);
    setStatus('completed');
    setStatusText('File received & saved!');

    const a = document.createElement('a');
    a.href = blobUrl;
    a.download = meta.name;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
  }

  const shareUrl = `${window.location.origin}/?room=${roomId}`;

  function copyLink() {
    navigator.clipboard.writeText(shareUrl);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  }

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 flex flex-col items-center justify-center p-4">
      <div className="w-full max-w-lg bg-slate-900/90 border border-slate-800 rounded-2xl shadow-2xl p-6 space-y-6">
        {/* Header */}
        <div className="flex items-center justify-between border-b border-slate-800 pb-4">
          <div className="flex items-center gap-2.5">
            <div className="p-2 bg-cyan-500/10 border border-cyan-500/30 rounded-xl text-cyan-400">
              <Zap className="w-6 h-6" />
            </div>
            <div>
              <h1 className="text-xl font-bold tracking-tight text-white">VeloceDrop</h1>
              <p className="text-xs text-slate-400">{NUM_LANES}-Lane Encrypted P2P File Transfer</p>
            </div>
          </div>
          <span className="inline-flex items-center gap-1.5 text-xs font-medium px-2.5 py-1 rounded-full bg-emerald-500/10 text-emerald-400 border border-emerald-500/20">
            <ShieldCheck className="w-3.5 h-3.5" /> End-to-End P2P
          </span>
        </div>

        {/* SENDER UI */}
        {mode === 'send' && (
          <div className="space-y-5">
            {status === 'idle' && (
              <label className="flex flex-col items-center justify-center border-2 border-dashed border-slate-700 hover:border-cyan-500/60 bg-slate-950/50 rounded-2xl p-10 cursor-pointer transition group">
                <div className="p-4 rounded-full bg-slate-800/80 group-hover:bg-cyan-500/15 text-cyan-400 mb-3 transition">
                  <Upload className="w-8 h-8" />
                </div>
                <span className="text-base font-semibold text-white">Select any file to share</span>
                <span className="text-xs text-slate-400 mt-1">
                  No size limit • Direct Wi-Fi / 5G WebRTC stream
                </span>
                <input type="file" className="hidden" onChange={handleFileSelect} />
              </label>
            )}

            {selectedFile && status !== 'idle' && (
              <div className="bg-slate-950/80 border border-slate-800 rounded-xl p-4 space-y-4">
                <div className="flex items-center gap-3">
                  <FileIcon className="w-8 h-8 text-cyan-400 shrink-0" />
                  <div className="min-w-0 flex-1">
                    <p className="text-sm font-semibold text-white truncate">{selectedFile.name}</p>
                    <p className="text-xs text-slate-400">{formatBytes(selectedFile.size)}</p>
                  </div>
                </div>

                {status === 'waiting' && (
                  <div className="space-y-2 pt-2 border-t border-slate-800">
                    <p className="text-xs text-slate-400">
                      One-time P2P link (keep this tab open until transfer finishes):
                    </p>
                    <div className="flex items-center gap-2">
                      <input
                        type="text"
                        readOnly
                        value={shareUrl}
                        className="w-full bg-slate-900 border border-slate-700 rounded-lg px-3 py-2 text-xs text-cyan-300 font-mono focus:outline-none"
                      />
                      <button
                        onClick={copyLink}
                        className="px-3.5 py-2 bg-cyan-500 hover:bg-cyan-400 text-slate-950 font-semibold rounded-lg text-xs flex items-center gap-1.5 shrink-0 transition"
                      >
                        {copied ? <Check className="w-4 h-4" /> : <Copy className="w-4 h-4" />}
                        {copied ? 'Copied' : 'Copy'}
                      </button>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        )}

        {/* RECEIVER UI */}
        {mode === 'receive' && (
          <div className="space-y-4">
            {incomingMeta ? (
              <div className="bg-slate-950/80 border border-slate-800 rounded-xl p-4 space-y-4">
                <div className="flex items-center gap-3">
                  <FileIcon className="w-8 h-8 text-cyan-400 shrink-0" />
                  <div className="min-w-0 flex-1">
                    <p className="text-sm font-semibold text-white truncate">{incomingMeta.name}</p>
                    <p className="text-xs text-slate-400">{formatBytes(incomingMeta.size)}</p>
                  </div>
                </div>

                <div className="flex items-center gap-2 text-xs text-slate-400 bg-slate-900 px-3 py-2 rounded-lg">
                  <HardDrive className="w-4 h-4 text-emerald-400 shrink-0" />
                  <span>Engine: {storageMode}</span>
                </div>

                {status === 'metadata' && (
                  <button
                    onClick={acceptIncomingFile}
                    className="w-full py-3 bg-cyan-500 hover:bg-cyan-400 text-slate-950 font-bold rounded-xl text-sm flex items-center justify-center gap-2 transition shadow-lg shadow-cyan-500/20"
                  >
                    <Download className="w-4 h-4" /> Accept & Save Directly to Device
                  </button>
                )}

                {status === 'completed' && downloadReadyUrl && (
                  <a
                    href={downloadReadyUrl}
                    download={incomingMeta.name}
                    className="w-full py-3 bg-emerald-500 hover:bg-emerald-400 text-slate-950 font-bold rounded-xl text-sm flex items-center justify-center gap-2 transition"
                  >
                    <Download className="w-4 h-4" /> Save File Again
                  </a>
                )}
              </div>
            ) : (
              <div className="bg-slate-950/60 border border-slate-800 rounded-xl p-6 text-center space-y-2">
                <Wifi className="w-7 h-7 text-cyan-400 mx-auto animate-pulse" />
                <p className="text-sm font-medium text-white">Room: {roomId}</p>
                <p className="text-xs text-slate-400">{statusText || 'Handshaking with peer...'}</p>
              </div>
            )}
          </div>
        )}

        {/* PROGRESS & TELEMETRY */}
        {(status === 'transferring' || status === 'completed') && (
          <div className="space-y-2 bg-slate-950/70 border border-slate-800 rounded-xl p-4">
            <div className="flex justify-between text-xs font-medium">
              <span className="text-slate-300">{progress}%</span>
              <span className="text-cyan-400 font-mono">{speedMbps} Mbps ({NUM_LANES} Lanes)</span>
            </div>
            <div className="w-full h-2.5 bg-slate-800 rounded-full overflow-hidden">
              <div
                className="h-full bg-gradient-to-r from-cyan-500 to-emerald-400 transition-all duration-300"
                style={{ width: `${progress}%` }}
              />
            </div>
          </div>
        )}

        {/* STATUS FOOTER */}
        {status !== 'idle' && (
          <div className="flex items-center justify-between text-xs pt-2 border-t border-slate-800/80">
            <span
              className={`flex items-center gap-1.5 ${
                status === 'error'
                  ? 'text-rose-400'
                  : status === 'completed'
                  ? 'text-emerald-400'
                  : 'text-slate-400'
              }`}
            >
              {status === 'error' && <AlertCircle className="w-4 h-4 shrink-0" />}
              {statusText}
            </span>
            {(status === 'completed' || status === 'error') && (
              <button
                onClick={() => {
                  window.location.href = window.location.origin;
                }}
                className="text-cyan-400 hover:underline flex items-center gap-1 shrink-0"
              >
                <RefreshCw className="w-3.5 h-3.5" /> New Transfer
              </button>
            )}
          </div>
        )}
      </div>
    </div>
  );
}git add frontend/src/App.jsx