import { Device } from 'mediasoup-client';

const ws = new WebSocket('ws://localhost:4000');

const localVideo = document.getElementById('localVideo');
const localStatus = document.getElementById('localStatus');
const remoteContainer = document.getElementById('remoteContainer');

const roomLabel = document.getElementById('roomLabel');
const nameLabel = document.getElementById('nameLabel');
const peerIdLabel = document.getElementById('peerIdLabel');

const toggleMicBtn = document.getElementById('toggleMicBtn');
const toggleCamBtn = document.getElementById('toggleCamBtn');
const leaveBtn = document.getElementById('leaveBtn');

const participantList = document.getElementById('participantList');
const toastContainer = document.getElementById('toastContainer');

const chatMessages = document.getElementById('chatMessages');
const chatInput = document.getElementById('chatInput');
const sendChatBtn = document.getElementById('sendChatBtn');

let device;
let sendTransport;
let recvTransport;
let localStream;
let localAudioProducer;
let localVideoProducer;
let localAudioContext;
let localAudioAnalyser;
let localAudioSource;
let audioLevelTimer;

let peerId;
let roomId;
let name;
let activeSpeakerPeerId = null;

let recvTransportReady = false;
let recvTransportReadyResolve;
const recvTransportReadyPromise = new Promise((resolve) => {
  recvTransportReadyResolve = resolve;
});

const consumedProducerIds = new Set();
const consumers = new Map();
const remotePeers = new Map();
const peerStates = new Map();

let audioUnlocked = false;

function getParam(key, fallback = '') {
  const v = new URLSearchParams(window.location.search).get(key);
  return v && v.trim() ? v.trim() : fallback;
}

function resolveRoomAndName() {
  roomId = getParam('room', prompt('room id?', 'test') || 'test');
  name = getParam('name', prompt('your name?', 'guest') || 'guest');

  roomLabel.textContent = roomId;
  nameLabel.textContent = name;
  document.getElementById('localTitle').textContent = `${name} (me)`;
}

function waitForMessage(action, predicate = () => true, timeout = 10000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      ws.removeEventListener('message', handler);
      reject(new Error(`waitForMessage timeout: ${action}`));
    }, timeout);

    const handler = (event) => {
      try {
        const msg = JSON.parse(event.data);
        console.log('[waitForMessage]', msg.action, msg.data);

        if (msg.action === action && predicate(msg.data, msg)) {
          clearTimeout(timer);
          ws.removeEventListener('message', handler);
          resolve(msg.data);
        }
      } catch (err) {
        console.error('waitForMessage parse error:', err);
      }
    };

    ws.addEventListener('message', handler);
  });
}

async function safelyPlay(el, label) {
  try {
    await el.play();
    console.log(`${label} play ok`);
  } catch (err) {
    console.error(`${label} play error:`, err);
  }
}

function showToast(text) {
  const toast = document.createElement('div');
  toast.className = 'toast';
  toast.textContent = text;
  toastContainer.appendChild(toast);

  setTimeout(() => {
    toast.remove();
  }, 2500);
}

function appendChatMessage({ peerName, text, timestamp, self = false }) {
  const row = document.createElement('div');
  row.className = `chat-message${self ? ' self' : ''}`;

  const meta = document.createElement('div');
  meta.className = 'chat-meta';

  const date = new Date(timestamp || Date.now());
  meta.textContent = `${peerName} · ${date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;

  const body = document.createElement('div');
  body.className = 'chat-body';
  body.textContent = text;

  row.appendChild(meta);
  row.appendChild(body);
  chatMessages.appendChild(row);
  chatMessages.scrollTop = chatMessages.scrollHeight;
}

function sendChat() {
  const text = chatInput.value.trim();
  if (!text) return;
  if (ws.readyState !== WebSocket.OPEN) return;

  ws.send(JSON.stringify({
    action: 'chatMessage',
    text
  }));

  appendChatMessage({
    peerName: name,
    text,
    timestamp: Date.now(),
    self: true
  });

  chatInput.value = '';
}

function bindUserGestureUnlock() {
  const unlock = async () => {
    audioUnlocked = true;

    for (const entry of remotePeers.values()) {
      entry.audioEl.muted = false;
      try {
        await entry.audioEl.play();
      } catch (err) {
        console.warn('audio unlock play error:', err);
      }
    }

    if (localAudioContext && localAudioContext.state === 'suspended') {
      try {
        await localAudioContext.resume();
      } catch (err) {
        console.warn('audioContext resume error:', err);
      }
    }

    window.removeEventListener('click', unlock);
    window.removeEventListener('touchstart', unlock);
    window.removeEventListener('keydown', unlock);
  };

  window.addEventListener('click', unlock, { passive: true });
  window.addEventListener('touchstart', unlock, { passive: true });
  window.addEventListener('keydown', unlock, { passive: true });
}

function notifyVideoStarted(consumerId) {
  ws.send(JSON.stringify({
    action: 'videoStarted',
    consumerId
  }));
}

function sendPeerState() {
  const audioTrack = localStream?.getAudioTracks?.()[0];
  const videoTrack = localStream?.getVideoTracks?.()[0];

  ws.send(JSON.stringify({
    action: 'updatePeerState',
    micEnabled: audioTrack ? audioTrack.enabled : false,
    camEnabled: videoTrack ? videoTrack.enabled : false
  }));
}

function renderParticipantList() {
  participantList.innerHTML = '';

  const peers = Array.from(peerStates.values()).sort((a, b) => {
    if (a.peerId === peerId) return -1;
    if (b.peerId === peerId) return 1;
    return a.peerName.localeCompare(b.peerName);
  });

  for (const item of peers) {
    const row = document.createElement('div');
    row.className = `participant-row${item.peerId === activeSpeakerPeerId ? ' speaking' : ''}`;

    const nameEl = document.createElement('div');
    nameEl.className = 'participant-name';
    nameEl.textContent = item.peerId === peerId ? `${item.peerName} (me)` : item.peerName;

    const stateEl = document.createElement('div');
    stateEl.className = 'participant-state';
    stateEl.textContent = `${item.micEnabled ? '🎤' : '🔇'} ${item.camEnabled ? '📷' : '🚫📷'}`;

    row.appendChild(nameEl);
    row.appendChild(stateEl);
    participantList.appendChild(row);
  }
}

function upsertPeerState(state) {
  peerStates.set(state.peerId, {
    peerId: state.peerId,
    peerName: state.peerName,
    micEnabled: !!state.micEnabled,
    camEnabled: !!state.camEnabled
  });
  renderParticipantList();
  updateRemoteTileState(state.peerId);
}

function removePeerState(remotePeerId) {
  peerStates.delete(remotePeerId);
  renderParticipantList();
}

function getPeerState(remotePeerId) {
  return peerStates.get(remotePeerId) || null;
}

function setActiveSpeaker(peerIdValue) {
  activeSpeakerPeerId = peerIdValue || null;
  renderParticipantList();

  for (const [id, entry] of remotePeers.entries()) {
    entry.wrapper.classList.toggle('speaking', id === activeSpeakerPeerId);
  }

  const localTile = document.getElementById('localTile');
  if (localTile) {
    localTile.classList.toggle('speaking', peerId === activeSpeakerPeerId);
  }
}

function getOrCreateRemoteTile(remotePeerId, remotePeerName) {
  let entry = remotePeers.get(remotePeerId);
  if (entry) return entry;

  const wrapper = document.createElement('div');
  wrapper.className = 'tile';

  const titleRow = document.createElement('div');
  titleRow.className = 'tile-title-row';

  const title = document.createElement('div');
  title.className = 'tile-title';
  title.textContent = remotePeerName || remotePeerId;

  const badges = document.createElement('div');
  badges.className = 'badges';

  const micBadge = document.createElement('span');
  micBadge.className = 'badge';
  const camBadge = document.createElement('span');
  camBadge.className = 'badge';

  badges.appendChild(micBadge);
  badges.appendChild(camBadge);

  titleRow.appendChild(title);
  titleRow.appendChild(badges);

  const videoWrap = document.createElement('div');
  videoWrap.className = 'video-wrap';

  const videoEl = document.createElement('video');
  videoEl.autoplay = true;
  videoEl.playsInline = true;
  videoEl.controls = true;
  videoEl.muted = true;

  const camOffOverlay = document.createElement('div');
  camOffOverlay.className = 'cam-off-overlay';
  camOffOverlay.textContent = '對方已關閉鏡頭';

  videoWrap.appendChild(videoEl);
  videoWrap.appendChild(camOffOverlay);

  const audioEl = document.createElement('audio');
  audioEl.autoplay = true;
  audioEl.controls = true;
  audioEl.muted = !audioUnlocked;

  const status = document.createElement('div');
  status.className = 'status';
  status.textContent = '等待媒體中...';

  const videoStream = new MediaStream();
  const audioStream = new MediaStream();

  videoEl.srcObject = videoStream;
  audioEl.srcObject = audioStream;

  wrapper.appendChild(titleRow);
  wrapper.appendChild(videoWrap);
  wrapper.appendChild(audioEl);
  wrapper.appendChild(status);

  remoteContainer.appendChild(wrapper);

  entry = {
    peerId: remotePeerId,
    peerName: remotePeerName,
    wrapper,
    title,
    micBadge,
    camBadge,
    videoEl,
    audioEl,
    status,
    camOffOverlay,
    videoStream,
    audioStream,
    producerIds: new Set()
  };

  remotePeers.set(remotePeerId, entry);
  updateRemoteTileState(remotePeerId);
  wrapper.classList.toggle('speaking', remotePeerId === activeSpeakerPeerId);
  return entry;
}

function updateRemoteTileState(remotePeerId) {
  const entry = remotePeers.get(remotePeerId);
  if (!entry) return;

  const state = getPeerState(remotePeerId);

  if (!state) {
    entry.micBadge.textContent = '🎤 ?';
    entry.camBadge.textContent = '📷 ?';
    entry.camOffOverlay.style.display = 'none';
    return;
  }

  entry.title.textContent = state.peerName;
  entry.micBadge.textContent = state.micEnabled ? '🎤 開啟' : '🔇 靜音';
  entry.camBadge.textContent = state.camEnabled ? '📷 開啟' : '🚫📷 關閉';

  const hasVideoTrack = entry.videoStream.getTracks().length > 0;
  entry.camOffOverlay.style.display = !state.camEnabled || !hasVideoTrack ? 'flex' : 'none';
}

async function createLocalMedia() {
  localStream = await navigator.mediaDevices.getUserMedia({
    video: {
      width: { ideal: 1280 },
      height: { ideal: 720 },
      frameRate: { ideal: 30 }
    },
    audio: true
  });

  localVideo.srcObject = localStream;
  localVideo.autoplay = true;
  localVideo.playsInline = true;
  localVideo.muted = true;
  localVideo.controls = true;

  localVideo.onloadedmetadata = async () => {
    await safelyPlay(localVideo, 'localVideo');
  };

  localStatus.textContent = '本地媒體已啟動';
}

function startAudioLevelMonitor() {
  const audioTrack = localStream?.getAudioTracks?.()[0];
  if (!audioTrack) return;

  const audioStream = new MediaStream([audioTrack]);

  localAudioContext = new (window.AudioContext || window.webkitAudioContext)();
  localAudioAnalyser = localAudioContext.createAnalyser();
  localAudioAnalyser.fftSize = 512;

  localAudioSource = localAudioContext.createMediaStreamSource(audioStream);
  localAudioSource.connect(localAudioAnalyser);

  const dataArray = new Uint8Array(localAudioAnalyser.fftSize);

  audioLevelTimer = setInterval(() => {
    if (!localAudioAnalyser) return;

    localAudioAnalyser.getByteTimeDomainData(dataArray);

    let sum = 0;
    for (let i = 0; i < dataArray.length; i += 1) {
      const centered = (dataArray[i] - 128) / 128;
      sum += centered * centered;
    }

    const rms = Math.sqrt(sum / dataArray.length);
    const audioEnabled = localStream?.getAudioTracks?.()[0]?.enabled;
    const level = audioEnabled ? rms : 0;

    ws.send(JSON.stringify({
      action: 'audioLevel',
      level
    }));
  }, 250);
}

async function createSendTransportAndProduce() {
  ws.send(JSON.stringify({ action: 'createTransport', direction: 'send' }));
  const transportInfo = await waitForMessage('transportCreated');

  sendTransport = device.createSendTransport(transportInfo);

  sendTransport.on('connect', ({ dtlsParameters }, callback, errback) => {
    waitForMessage(
      'transportConnected',
      (data) => !data || !data.transportId || data.transportId === sendTransport.id,
      10000
    )
      .then(() => callback())
      .catch(errback);

    ws.send(JSON.stringify({
      action: 'connectTransport',
      transportId: sendTransport.id,
      dtlsParameters
    }));
  });

  sendTransport.on('produce', ({ kind, rtpParameters }, callback, errback) => {
    waitForMessage(
      'produced',
      (data) => data && data.kind === kind && data.peerId === peerId,
      10000
    )
      .then((data) => callback({ id: data.producerId }))
      .catch(errback);

    ws.send(JSON.stringify({
      action: 'produce',
      transportId: sendTransport.id,
      kind,
      rtpParameters
    }));
  });

  const videoTrack = localStream.getVideoTracks()[0];
  const audioTrack = localStream.getAudioTracks()[0];

  localVideoProducer = await sendTransport.produce({
    track: videoTrack,
    encodings: [{ maxBitrate: 1500000 }],
    codecOptions: {
      videoGoogleStartBitrate: 1000
    }
  });

  localAudioProducer = await sendTransport.produce({
    track: audioTrack
  });

  console.log('local producers created');
}

async function createRecvTransport() {
  ws.send(JSON.stringify({ action: 'createTransport', direction: 'recv' }));
  const transportInfo = await waitForMessage('transportCreated');

  recvTransport = device.createRecvTransport(transportInfo);

  recvTransport.on('connect', ({ dtlsParameters }, callback, errback) => {
    waitForMessage(
      'transportConnected',
      (data) => !data || !data.transportId || data.transportId === recvTransport.id,
      10000
    )
      .then(() => {
        recvTransportReady = true;
        recvTransportReadyResolve();
        callback();
      })
      .catch(errback);

    ws.send(JSON.stringify({
      action: 'connectTransport',
      transportId: recvTransport.id,
      dtlsParameters
    }));
  });
}

async function ensureRecvTransportReady() {
  if (recvTransportReady) return;
  await recvTransportReadyPromise;
}

function attachRemoteTrack(consumer, producerMeta) {
  const entry = getOrCreateRemoteTile(producerMeta.peerId, producerMeta.peerName);
  entry.producerIds.add(producerMeta.producerId);

  if (consumer.kind === 'video') {
    entry.videoStream.addTrack(consumer.track);
    entry.status.textContent = '收到視訊中';
    updateRemoteTileState(producerMeta.peerId);

    entry.videoEl.onloadedmetadata = async () => {
      notifyVideoStarted(consumer.id);
      await safelyPlay(entry.videoEl, `video:${producerMeta.peerName}`);
    };

    entry.videoEl.oncanplay = async () => {
      notifyVideoStarted(consumer.id);
      await safelyPlay(entry.videoEl, `video:${producerMeta.peerName}`);
    };

    consumer.track.onunmute = async () => {
      notifyVideoStarted(consumer.id);
      await safelyPlay(entry.videoEl, `video:${producerMeta.peerName}`);
      updateRemoteTileState(producerMeta.peerId);
    };
  } else if (consumer.kind === 'audio') {
    entry.audioStream.addTrack(consumer.track);
    entry.status.textContent = entry.videoStream.getTracks().length > 0 ? '收到音訊中' : '僅音訊';
    updateRemoteTileState(producerMeta.peerId);

    entry.audioEl.onloadedmetadata = async () => {
      await safelyPlay(entry.audioEl, `audio:${producerMeta.peerName}`);
      if (audioUnlocked) {
        entry.audioEl.muted = false;
        await safelyPlay(entry.audioEl, `audio:${producerMeta.peerName}`);
      }
    };

    consumer.track.onunmute = async () => {
      await safelyPlay(entry.audioEl, `audio:${producerMeta.peerName}`);
      if (audioUnlocked) {
        entry.audioEl.muted = false;
        await safelyPlay(entry.audioEl, `audio:${producerMeta.peerName}`);
      }
    };
  }
}

async function consumeProducer(producerMeta) {
  const { producerId, peerId: remotePeerId } = producerMeta;

  if (!device || !recvTransport) return;
  if (consumedProducerIds.has(producerId)) return;
  if (remotePeerId === peerId) return;

  consumedProducerIds.add(producerId);

  try {
    ws.send(JSON.stringify({
      action: 'consume',
      transportId: recvTransport.id,
      producerId,
      rtpCapabilities: device.rtpCapabilities
    }));

    const consumerInfo = await waitForMessage(
      'consuming',
      (data) => data && data.producerId === producerId,
      10000
    );

    if (consumerInfo.peerId === peerId) {
      consumedProducerIds.delete(producerId);
      return;
    }

    const consumer = await recvTransport.consume({
      id: consumerInfo.id,
      producerId: consumerInfo.producerId,
      kind: consumerInfo.kind,
      rtpParameters: consumerInfo.rtpParameters
    });

    consumers.set(producerId, {
      consumer,
      remotePeerId: consumerInfo.peerId,
      kind: consumer.kind
    });

    await ensureRecvTransportReady();

    attachRemoteTrack(consumer, {
      producerId,
      peerId: consumerInfo.peerId,
      peerName: consumerInfo.peerName,
      kind: consumerInfo.kind
    });

    ws.send(JSON.stringify({
      action: 'resumeConsumer',
      consumerId: consumer.id,
      producerId
    }));

    await waitForMessage(
      'consumerResumed',
      (data) => data && data.consumerId === consumer.id,
      5000
    ).catch(() => {});

    await consumer.resume();

    consumer.on('transportclose', () => {
      closeConsumerByProducerId(producerId);
    });

    consumer.on('trackended', () => {
      closeConsumerByProducerId(producerId);
    });

    console.log('consumed producer:', producerId);
  } catch (err) {
    console.error('consumeProducer error:', producerId, err);
    consumedProducerIds.delete(producerId);
  }
}

function closeConsumerByProducerId(producerId) {
  const item = consumers.get(producerId);
  if (!item) return;

  const { consumer, remotePeerId } = item;

  try {
    consumer.close();
  } catch (err) {
    console.warn('consumer close error:', err);
  }

  const entry = remotePeers.get(remotePeerId);
  if (entry) {
    const stream = consumer.kind === 'video' ? entry.videoStream : entry.audioStream;

    for (const track of stream.getTracks()) {
      if (track.id === consumer.track.id) {
        stream.removeTrack(track);
      }
    }

    entry.producerIds.delete(producerId);

    if (
      entry.videoStream.getTracks().length === 0 &&
      entry.audioStream.getTracks().length === 0
    ) {
      entry.wrapper.remove();
      remotePeers.delete(remotePeerId);
    } else {
      updateRemoteTileState(remotePeerId);
      if (
        entry.videoStream.getTracks().length === 0 &&
        entry.audioStream.getTracks().length > 0
      ) {
        entry.status.textContent = '僅音訊';
      }
    }
  }

  consumers.delete(producerId);
  consumedProducerIds.delete(producerId);
}

function updateMicButton() {
  const audioTrack = localStream?.getAudioTracks?.()[0];
  if (!audioTrack) return;
  toggleMicBtn.textContent = audioTrack.enabled ? '關閉麥克風' : '開啟麥克風';
}

function updateCamButton() {
  const videoTrack = localStream?.getVideoTracks?.()[0];
  if (!videoTrack) return;
  toggleCamBtn.textContent = videoTrack.enabled ? '關閉鏡頭' : '開啟鏡頭';
}

function bindControls() {
  toggleMicBtn.onclick = () => {
    const track = localStream?.getAudioTracks?.()[0];
    if (!track) return;
    track.enabled = !track.enabled;
    updateMicButton();
    sendPeerState();
  };

  toggleCamBtn.onclick = () => {
    const track = localStream?.getVideoTracks?.()[0];
    if (!track) return;
    track.enabled = !track.enabled;
    updateCamButton();
    sendPeerState();
  };

  leaveBtn.onclick = () => {
    ws.close();
    window.location.href = '/';
  };

  sendChatBtn.onclick = sendChat;

  chatInput.addEventListener('keydown', (event) => {
    if (event.key === 'Enter') {
      event.preventDefault();
      sendChat();
    }
  });
}

resolveRoomAndName();
bindUserGestureUnlock();
bindControls();

ws.onopen = async () => {
  try {
    console.log('room ws connected');

    ws.send(JSON.stringify({
      action: 'joinRoom',
      roomId,
      name,
      role: 'participant'
    }));

    const joined = await waitForMessage('joinedRoom');
    peerId = joined.peerId;
    peerIdLabel.textContent = peerId;

    const routerRtpCapabilities = await waitForMessage('routerRtpCapabilities');

    device = new Device();
    await device.load({ routerRtpCapabilities });

    await createLocalMedia();
    updateMicButton();
    updateCamButton();

    peerStates.set(peerId, {
      peerId,
      peerName: name,
      micEnabled: true,
      camEnabled: true
    });
    renderParticipantList();

    await createSendTransportAndProduce();
    await createRecvTransport();

    sendPeerState();
    startAudioLevelMonitor();

    ws.addEventListener('message', async (event) => {
      try {
        const msg = JSON.parse(event.data);

        if (msg.action === 'producerList') {
          for (const item of msg.data) {
            await consumeProducer(item);
          }
        }

        if (msg.action === 'newProducer') {
          await consumeProducer(msg.data);
        }

        if (msg.action === 'producerClosed') {
          closeConsumerByProducerId(msg.data.producerId);
        }

        if (msg.action === 'consumeError') {
          console.error('consumeError:', msg.data);
          if (msg.data?.producerId) {
            consumedProducerIds.delete(msg.data.producerId);
          }
        }

        if (msg.action === 'peerList') {
          peerStates.clear();
          for (const item of msg.data) {
            upsertPeerState(item);
          }
        }

        if (msg.action === 'peerJoined') {
          upsertPeerState(msg.data);
          if (msg.data.peerId !== peerId) {
            showToast(`${msg.data.peerName} 加入房間`);
          }
        }

        if (msg.action === 'peerLeft') {
          removePeerState(msg.data.peerId);
          if (msg.data.peerId !== peerId) {
            showToast(`${msg.data.peerName} 離開房間`);
          }
        }

        if (msg.action === 'peerStateChanged') {
          upsertPeerState(msg.data);
        }

        if (msg.action === 'activeSpeaker') {
          setActiveSpeaker(msg.data?.peerId || null);
        }

        if (msg.action === 'chatMessage') {
          const own = msg.data.peerId === peerId;
          if (!own) {
            appendChatMessage({
              peerName: msg.data.peerName,
              text: msg.data.text,
              timestamp: msg.data.timestamp,
              self: false
            });
          }
        }
      } catch (err) {
        console.error('room message handler error:', err);
      }
    });

    ws.send(JSON.stringify({ action: 'getProducers' }));
    console.log('room joined:', roomId, name);
  } catch (err) {
    console.error('room init error:', err);
    localStatus.textContent = `初始化失敗: ${err.message}`;
  }
};

ws.onerror = (err) => {
  console.error('ws error:', err);
};

ws.onclose = () => {
  console.log('room ws closed');

  if (audioLevelTimer) clearInterval(audioLevelTimer);

  if (localAudioSource) {
    try {
      localAudioSource.disconnect();
    } catch {}
  }

  if (localAudioAnalyser) {
    try {
      localAudioAnalyser.disconnect();
    } catch {}
  }

  if (localAudioContext) {
    try {
      localAudioContext.close();
    } catch {}
  }

  if (localAudioProducer) {
    try {
      localAudioProducer.close();
    } catch {}
  }

  if (localVideoProducer) {
    try {
      localVideoProducer.close();
    } catch {}
  }

  if (localStream) {
    for (const track of localStream.getTracks()) {
      try {
        track.stop();
      } catch {}
    }
  }

  for (const [, item] of consumers.entries()) {
    try {
      item.consumer.close();
    } catch {}
  }

  consumers.clear();
  consumedProducerIds.clear();

  for (const [, entry] of remotePeers.entries()) {
    entry.wrapper.remove();
  }
  remotePeers.clear();

  peerStates.clear();
  participantList.innerHTML = '';
  chatMessages.innerHTML = '';
};