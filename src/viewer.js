import { Device } from 'mediasoup-client';

const ws = new WebSocket('ws://localhost:4000');

const remoteVideo = document.getElementById('remoteVideo');
const remoteAudio = document.getElementById('remoteAudio');

let device;
let recvTransport;
let transportReady = false;
let transportReadyPromiseResolve;
const transportReadyPromise = new Promise((resolve) => {
  transportReadyPromiseResolve = resolve;
});

const consumedProducerIds = new Set();
const consumers = new Map();

let audioUnlocked = false;
let pendingAudioElement = null;
let videoStatsTimer = null;
let videoDebugTimer = null;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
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

async function ensureTransportReady() {
  if (transportReady) return;
  await transportReadyPromise;
}

async function safelyPlayMedia(el, label) {
  try {
    await el.play();
    console.log(`${label} play ok`);
    return true;
  } catch (err) {
    console.error(`${label} play error:`, err);
    return false;
  }
}

async function unlockAudioPlayback() {
  if (audioUnlocked) return;
  audioUnlocked = true;

  console.log('unlockAudioPlayback');

  if (pendingAudioElement) {
    pendingAudioElement.muted = false;
    await safelyPlayMedia(pendingAudioElement, 'remoteAudio');
  }
}

function bindUserGestureUnlock() {
  const unlock = async () => {
    await unlockAudioPlayback();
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

function stopVideoDebug() {
  if (videoStatsTimer) {
    clearInterval(videoStatsTimer);
    videoStatsTimer = null;
  }

  if (videoDebugTimer) {
    clearInterval(videoDebugTimer);
    videoDebugTimer = null;
  }
}

function attachVideoConsumer(consumer) {
  const stream = new MediaStream([consumer.track]);
  let notified = false;

  const markStarted = () => {
    if (notified) return;
    notified = true;
    notifyVideoStarted(consumer.id);
  };

  remoteVideo.srcObject = stream;
  remoteVideo.autoplay = true;
  remoteVideo.playsInline = true;
  remoteVideo.controls = true;
  remoteVideo.muted = true;

  remoteVideo.onloadedmetadata = async () => {
    console.log('remoteVideo metadata loaded');
    markStarted();
    await safelyPlayMedia(remoteVideo, 'remoteVideo');
  };

  remoteVideo.onloadeddata = async () => {
    console.log('remoteVideo loadeddata');
    markStarted();
    await safelyPlayMedia(remoteVideo, 'remoteVideo');
  };

  remoteVideo.oncanplay = async () => {
    console.log('remoteVideo canplay');
    markStarted();
    await safelyPlayMedia(remoteVideo, 'remoteVideo');
  };

  consumer.track.onunmute = async () => {
    console.log('video track unmuted');
    markStarted();
    await safelyPlayMedia(remoteVideo, 'remoteVideo');
  };

  stopVideoDebug();

  videoStatsTimer = setInterval(async () => {
    try {
      const stats = await consumer.getStats();
      console.log('videoConsumer stats:', stats);
    } catch (err) {
      console.error('videoConsumer getStats error:', err);
    }
  }, 3000);

  videoDebugTimer = setInterval(() => {
    console.log('remoteVideo readyState:', remoteVideo.readyState);
    console.log('remoteVideo currentTime:', remoteVideo.currentTime);
    console.log('video track muted:', consumer.track.muted);
    console.log('video track readyState:', consumer.track.readyState);
  }, 3000);
}

function attachAudioConsumer(consumer) {
  const stream = new MediaStream([consumer.track]);

  remoteAudio.srcObject = stream;
  remoteAudio.autoplay = true;
  remoteAudio.playsInline = true;
  remoteAudio.controls = true;
  remoteAudio.muted = true;
  pendingAudioElement = remoteAudio;

  remoteAudio.onloadedmetadata = async () => {
    console.log('remoteAudio metadata loaded');
    const ok = await safelyPlayMedia(remoteAudio, 'remoteAudio');

    if (ok && audioUnlocked) {
      remoteAudio.muted = false;
      await safelyPlayMedia(remoteAudio, 'remoteAudio');
    }
  };

  consumer.track.onunmute = async () => {
    console.log('audio track unmuted');
    const ok = await safelyPlayMedia(remoteAudio, 'remoteAudio');

    if (ok && audioUnlocked) {
      remoteAudio.muted = false;
      await safelyPlayMedia(remoteAudio, 'remoteAudio');
    }
  };
}

async function consumeProducer(producerId, kindHint) {
  if (!device || !recvTransport) return;

  if (consumedProducerIds.has(producerId)) {
    console.log('already consumed producer:', producerId);
    return;
  }

  consumedProducerIds.add(producerId);

  try {
    console.log('consumeProducer start:', producerId, kindHint);

    ws.send(JSON.stringify({
      action: 'consume',
      transportId: recvTransport.id,
      producerId,
      rtpCapabilities: device.rtpCapabilities
    }));

    const consumerInfo = await waitForMessage(
      'consuming',
      (data) => data && data.producerId === producerId
    );

    console.log('consumerInfo:', consumerInfo);

    const consumer = await recvTransport.consume({
      id: consumerInfo.id,
      producerId: consumerInfo.producerId,
      kind: consumerInfo.kind,
      rtpParameters: consumerInfo.rtpParameters
    });

    consumers.set(producerId, consumer);

    console.log('consumer created:', consumer.id, consumer.kind);

    await ensureTransportReady();
    await sleep(50);

    if (consumer.kind === 'video') {
      attachVideoConsumer(consumer);
    } else if (consumer.kind === 'audio') {
      attachAudioConsumer(consumer);
    }

    ws.send(JSON.stringify({
      action: 'resumeConsumer',
      consumerId: consumer.id,
      producerId
    }));

    console.log('resumeConsumer sent:', consumer.id);

    try {
      await waitForMessage(
        'consumerResumed',
        (data) =>
          data &&
          (
            data.consumerId === consumer.id ||
            data.producerId === producerId
          ),
        5000
      );
      console.log('consumerResumed ack:', consumer.id);
    } catch (err) {
      console.warn('consumerResumed ack timeout:', consumer.id);
    }

    await consumer.resume();
    console.log('local consumer resumed:', consumer.id);

    consumer.on('transportclose', () => {
      console.log('consumer transport closed:', consumer.id);
      closeConsumerByProducerId(producerId);
    });

    consumer.on('trackended', () => {
      console.log('consumer track ended:', consumer.id);
      closeConsumerByProducerId(producerId);
    });
  } catch (err) {
    console.error('consumeProducer error:', producerId, err);
    consumedProducerIds.delete(producerId);
  }
}

function closeConsumerByProducerId(producerId) {
  const consumer = consumers.get(producerId);
  if (!consumer) return;

  try {
    consumer.close();
  } catch (err) {
    console.warn('consumer close error:', err);
  }

  if (consumer.kind === 'video' && remoteVideo.srcObject) {
    remoteVideo.srcObject = null;
    stopVideoDebug();
  }

  if (consumer.kind === 'audio' && remoteAudio.srcObject) {
    remoteAudio.srcObject = null;
    pendingAudioElement = null;
  }

  consumers.delete(producerId);
  consumedProducerIds.delete(producerId);

  console.log('consumer removed for producer:', producerId);
}

ws.onopen = async () => {
  try {
    console.log('viewer ws connected');
    bindUserGestureUnlock();

    ws.send(JSON.stringify({
      action: 'join',
      role: 'viewer'
    }));

    const routerRtpCapabilities = await waitForMessage('routerRtpCapabilities');
    console.log('routerRtpCapabilities:', routerRtpCapabilities);

    device = new Device();
    await device.load({ routerRtpCapabilities });
    console.log('device loaded');

    ws.send(JSON.stringify({ action: 'createTransport' }));
    const transportInfo = await waitForMessage('transportCreated');
    console.log('transportInfo:', transportInfo);

    recvTransport = device.createRecvTransport(transportInfo);
    console.log('recvTransport created:', recvTransport.id);

    recvTransport.on('connect', ({ dtlsParameters }, callback, errback) => {
      console.log('recvTransport connect event');

      waitForMessage(
        'transportConnected',
        (data) => !data || !data.transportId || data.transportId === recvTransport.id,
        10000
      )
        .then(() => {
          transportReady = true;
          transportReadyPromiseResolve();
          console.log('transport connected ack');
          callback();
        })
        .catch((err) => {
          console.error('transport connect wait error:', err);
          errback(err);
        });

      ws.send(JSON.stringify({
        action: 'connectTransport',
        transportId: recvTransport.id,
        dtlsParameters
      }));
    });

    ws.addEventListener('message', async (event) => {
      try {
        const msg = JSON.parse(event.data);
        console.log('viewer ws message:', msg.action, msg.data);

        if (msg.action === 'producerList') {
          for (const item of msg.data) {
            await consumeProducer(item.producerId, item.kind);
          }
        }

        if (msg.action === 'newProducer') {
          await consumeProducer(msg.data.producerId, msg.data.kind);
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
      } catch (err) {
        console.error('ws message handler error:', err);
      }
    });

    ws.send(JSON.stringify({ action: 'getProducers' }));
    console.log('getProducers sent');
  } catch (err) {
    console.error('viewer error:', err);
  }
};

ws.onerror = (err) => {
  console.error('ws error:', err);
};

ws.onclose = () => {
  console.log('viewer ws closed');

  stopVideoDebug();

  for (const [, consumer] of consumers) {
    try {
      consumer.close();
    } catch (err) {
      console.warn('consumer close on ws close error:', err);
    }
  }

  consumers.clear();
  consumedProducerIds.clear();
  pendingAudioElement = null;

  if (remoteVideo) remoteVideo.srcObject = null;
  if (remoteAudio) remoteAudio.srcObject = null;
};