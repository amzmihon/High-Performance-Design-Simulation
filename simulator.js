/**
 * Outsourcer Hub - Architecture Simulator
 * CORRECT FLOW:
 * User → Cloudflare → K8s → Traefik → Pod → Redis
 *   → HIT: Return immediately to user
 *   → MISS: Kafka Regional → MirrorMaker Central → Microservices → SQL Servers → Response
 */

// ============================================
// CONFIGURATION
// ============================================

const CONFIG = {
    REGIONS: {
        bd: { name: 'Bangladesh', minPods: 2, maxPods: 6, pods: [], load: 0, hasDatabase: true, users: ['user-bd-1', 'user-bd-2', 'user-bd-3'], dbWrites: 0, cacheHits: 0 },
        india: { name: 'India (DR)', minPods: 2, maxPods: 5, pods: [], load: 0, hasDatabase: false, users: ['user-in-1', 'user-in-2', 'user-in-3'], dbWrites: 0, cacheHits: 0 },
        uae: { name: 'UAE/Dubai', minPods: 2, maxPods: 4, pods: [], load: 0, hasDatabase: true, users: ['user-uae-1', 'user-uae-2'], dbWrites: 0, cacheHits: 0 },
        aws: { name: 'Singapore', minPods: 2, maxPods: 8, pods: [], load: 0, hasDatabase: true, users: ['user-us-1', 'user-us-2', 'user-uk-1', 'user-us-3'], dbWrites: 0, cacheHits: 0 }
    },
    KAFKA_PARTITIONS: 3,
    KAFKA_TOPICS: {
        orders: { count: 0, icon: '🛝' },
        payments: { count: 0, icon: '💳' },
        notifications: { count: 0, icon: '🔔' },
        analytics: { count: 0, icon: '📈' }
    },
    TOPIC_NAMES: ['orders', 'payments', 'notifications', 'analytics'],
    CONSUMER_GROUPS: {
        'order-service': { lag: 0 },
        'payment-service': { lag: 0 },
        'notification-svc': { lag: 0 },
        'analytics-service': { lag: 0 }
    },
    CACHE_HIT_RATE: 0.4,
    SCALE_UP: 70,
    SCALE_DOWN: 30,
    TICK_INTERVAL: 500,
    PARTICLE_SPEED: 700,
    SCALE_CHECK: 1500,
    LOAD_PER_POD: 18,
    POD_COOLDOWN: 8000 // Pods stay alive for at least 8 seconds before scale-down
};

// ============================================
// STATE
// ============================================

const state = {
    running: false,
    totalRequests: 0,
    kafkaEvents: 0,
    cdcSyncs: 0,
    cacheHits: 0,
    cacheMisses: 0,
    kafkaMsgId: 0,
    tickInterval: null,
    scaleInterval: null,
    consumerInterval: null
};

// ============================================
// DOM ELEMENTS
// ============================================

const DOM = {
    particles: document.getElementById('particles'),
    statRequests: document.getElementById('stat-requests'),
    statPods: document.getElementById('stat-pods'),
    statKafka: document.getElementById('stat-kafka'),
    statCdc: document.getElementById('stat-cdc'),
    btnStart: document.getElementById('btn-start'),
    btnTraffic: document.getElementById('btn-traffic'),
    btnDeploy: document.getElementById('btn-deploy'),
    btnReset: document.getElementById('btn-reset'),
    loadBd: document.getElementById('load-bd'),
    loadIndia: document.getElementById('load-india'),
    loadUae: document.getElementById('load-uae'),
    loadAws: document.getElementById('load-aws'),
    loadBdPct: document.getElementById('load-bd-pct'),
    loadIndiaPct: document.getElementById('load-india-pct'),
    loadUaePct: document.getElementById('load-uae-pct'),
    loadAwsPct: document.getElementById('load-aws-pct'),
    podsBdCount: document.getElementById('pods-bd-count'),
    podsIndiaCount: document.getElementById('pods-india-count'),
    podsUaeCount: document.getElementById('pods-uae-count'),
    podsAwsCount: document.getElementById('pods-aws-count'),
    cgOrder: document.getElementById('cg-order'),
    cgAnalytics: document.getElementById('cg-analytics'),
    cgNotify: document.getElementById('cg-notify'),
    cgCache: document.getElementById('cg-cache'),
    dbBdWrites: document.getElementById('db-bd-writes'),
    dbUaeWrites: document.getElementById('db-uae-writes'),
    dbAwsReads: document.getElementById('db-aws-reads'),
    // Kafka topic elements (panel)
    topicOrders: document.getElementById('topic-orders'),
    topicPayments: document.getElementById('topic-payments'),
    topicNotifications: document.getElementById('topic-notifications'),
    topicAnalytics: document.getElementById('topic-analytics'),
    // Kafka topic elements (SVG visual)
    topicSvgOrders: document.getElementById('topic-svg-orders'),
    topicSvgPayments: document.getElementById('topic-svg-payments'),
    topicSvgNotifications: document.getElementById('topic-svg-notifications'),
    topicSvgAnalytics: document.getElementById('topic-svg-analytics'),
    // Topic boxes for animation
    topicBoxOrders: document.getElementById('topic-visual-orders'),
    topicBoxPayments: document.getElementById('topic-visual-payments'),
    topicBoxNotifications: document.getElementById('topic-visual-notifications'),
    topicBoxAnalytics: document.getElementById('topic-visual-analytics'),
    eventsLog: document.getElementById('events-log')
};

// ============================================
// POSITIONS
// ============================================

const POS = {
    users: {
        'user-bd-1': { x: 100, y: 145 }, 'user-bd-2': { x: 140, y: 145 }, 'user-bd-3': { x: 180, y: 145 },
        'user-in-1': { x: 430, y: 145 }, 'user-in-2': { x: 470, y: 145 }, 'user-in-3': { x: 510, y: 145 },
        'user-uae-1': { x: 780, y: 145 }, 'user-uae-2': { x: 820, y: 145 },
        'user-us-1': { x: 1100, y: 145 }, 'user-us-2': { x: 1140, y: 145 }, 'user-uk-1': { x: 1180, y: 145 }, 'user-us-3': { x: 1220, y: 145 }
    },
    cloudflare: { x: 800, y: 50 },
    clusters: { bd: { x: 210, y: 350 }, india: { x: 560, y: 350 }, uae: { x: 910, y: 350 }, aws: { x: 1260, y: 350 } },
    traefik: { bd: { x: 110, y: 320 }, india: { x: 460, y: 320 }, uae: { x: 810, y: 320 }, aws: { x: 1160, y: 320 } },
    redis: { bd: { x: 220, y: 320 }, india: { x: 570, y: 320 }, uae: { x: 920, y: 320 }, aws: { x: 1270, y: 320 } },
    pods: { bd: { x: 160, y: 380 }, india: { x: 510, y: 380 }, uae: { x: 860, y: 380 }, aws: { x: 1210, y: 380 } },
    kafka: { bd: { x: 160, y: 495 }, india: { x: 510, y: 495 }, uae: { x: 860, y: 495 }, aws: { x: 1215, y: 495 } },
    kafkaCentral: { x: 800, y: 590 },
    databases: { bd: { x: 220, y: 820 }, uae: { x: 830, y: 820 }, aws: { x: 1190, y: 820 } }
};

// ============================================
// INITIALIZATION
// ============================================

function init() {
    DOM.btnStart.addEventListener('click', toggleSimulation);
    DOM.btnTraffic.addEventListener('click', trafficBurst);
    DOM.btnDeploy.addEventListener('click', triggerDeploy);
    DOM.btnReset.addEventListener('click', resetSimulation);

    Object.keys(CONFIG.REGIONS).forEach(r => {
        for (let i = 0; i < CONFIG.REGIONS[r].minPods; i++) addPod(r);
    });
    updateUI();
}

// ============================================
// POD MANAGEMENT
// ============================================

function addPod(regionId) {
    CONFIG.REGIONS[regionId].pods.push({
        id: `pod-${Date.now()}`,
        load: 0,
        createdAt: Date.now() // Track creation time for cooldown
    });
    renderPods(regionId);
    updatePodCounts();
}

function removePod(regionId) {
    const region = CONFIG.REGIONS[regionId];
    if (region.pods.length <= region.minPods) return false;
    region.pods.pop();
    renderPods(regionId);
    updatePodCounts();
    return true;
}

function renderPods(regionId) {
    const region = CONFIG.REGIONS[regionId];
    const container = document.getElementById(`pods-${regionId}`);
    if (!container) return;

    container.innerHTML = '';
    region.pods.forEach((pod, idx) => {
        const x = (idx % 4) * 55;
        const y = Math.floor(idx / 4) * 38;
        const loadClass = pod.load >= 90 ? 'critical' : (pod.load >= 70 ? 'warning' : '');

        const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
        g.innerHTML = `
            <rect class="pod-rect ${loadClass}" x="${x}" y="${y}" width="50" height="32" rx="4"/>
            <text x="${x + 25}" y="${y + 12}" class="pod-label">🐳 p${idx + 1}</text>
            <text x="${x + 25}" y="${y + 25}" class="pod-cpu ${loadClass}">${Math.round(pod.load)}%</text>
        `;
        container.appendChild(g);
    });
}

function updatePodCounts() {
    const r = CONFIG.REGIONS;
    DOM.podsBdCount.textContent = r.bd.pods.length;
    DOM.podsIndiaCount.textContent = r.india.pods.length;
    DOM.podsUaeCount.textContent = r.uae.pods.length;
    DOM.podsAwsCount.textContent = r.aws.pods.length;
    DOM.statPods.textContent = r.bd.pods.length + r.india.pods.length + r.uae.pods.length + r.aws.pods.length;
}

// ============================================
// SIMULATION CONTROL
// ============================================

function toggleSimulation() {
    state.running ? stopSimulation() : startSimulation();
}

function startSimulation() {
    state.running = true;
    DOM.btnStart.textContent = '⏸ Pause';
    state.tickInterval = setInterval(simulationTick, CONFIG.TICK_INTERVAL);
    state.scaleInterval = setInterval(checkScaling, CONFIG.SCALE_CHECK);
    state.consumerInterval = setInterval(processConsumers, 300);
    logEvent('▶ Simulation started', 'success');
}

function stopSimulation() {
    state.running = false;
    DOM.btnStart.textContent = '▶ Resume';
    clearInterval(state.tickInterval);
    clearInterval(state.scaleInterval);
    clearInterval(state.consumerInterval);
}

function resetSimulation() {
    stopSimulation();
    state.totalRequests = 0;
    state.kafkaEvents = 0;
    state.cdcSyncs = 0;
    state.cacheHits = 0;
    state.cacheMisses = 0;
    state.kafkaMsgId = 0;

    Object.keys(CONFIG.CONSUMER_GROUPS).forEach(cg => CONFIG.CONSUMER_GROUPS[cg].lag = 0);
    Object.keys(CONFIG.KAFKA_TOPICS).forEach(t => CONFIG.KAFKA_TOPICS[t].count = 0);

    Object.keys(CONFIG.REGIONS).forEach(r => {
        const region = CONFIG.REGIONS[r];
        region.pods = [];
        region.load = 0;
        region.dbWrites = 0;
        region.cacheHits = 0;
        for (let i = 0; i < region.minPods; i++) addPod(r);
    });

    DOM.particles.innerHTML = '';
    DOM.eventsLog.innerHTML = '<div class="event info">System ready.</div>';
    DOM.btnStart.textContent = '▶ Start';
    updateUI();
}

function trafficBurst() {
    if (!state.running) startSimulation();

    logEvent('⚡ TRAFFIC SPIKE! Incoming user surge...', 'warning');

    // Massive traffic spike - simulate sudden user surge
    Object.keys(CONFIG.REGIONS).forEach(r => {
        const region = CONFIG.REGIONS[r];

        // Spike load to critical levels immediately
        region.load = 95;

        // Send many requests rapidly
        for (let wave = 0; wave < 3; wave++) {
            region.users.forEach((u, i) => {
                setTimeout(() => sendRequest(r, u), wave * 200 + i * 50);
            });
        }
    });

    // Trigger immediate scaling check
    setTimeout(() => {
        logEvent('🚨 Load threshold exceeded! HPA triggering...', 'error');
        checkScaling();
    }, 500);

    // Second wave of scaling
    setTimeout(() => checkScaling(), 1200);
    setTimeout(() => checkScaling(), 1900);
}

function triggerDeploy() {
    logEvent('🚀 CI/CD Pipeline triggered', 'deploy');
    const steps = ['cicd-dev', 'cicd-github', 'cicd-actions', 'cicd-docker', 'cicd-registry', 'cicd-argocd', 'cicd-deploy'];
    steps.forEach((s, i) => {
        setTimeout(() => {
            const el = document.getElementById(s);
            if (el) { el.classList.add('cicd-active'); setTimeout(() => el.classList.remove('cicd-active'), 400); }
            if (i === steps.length - 1) logEvent('☸️ ArgoCD synced all 4 clusters', 'deploy');
        }, i * 350);
    });
}

function simulationTick() {
    Object.keys(CONFIG.REGIONS).forEach(r => {
        const region = CONFIG.REGIONS[r];

        // Random request (less frequent)
        if (Math.random() < 0.2) {
            const u = region.users[Math.floor(Math.random() * region.users.length)];
            sendRequest(r, u);
        }

        // Load gradually decays (not instant reset) - makes HPA scaling visible
        const baseLoad = (region.users.length * 4) / (region.pods.length * CONFIG.LOAD_PER_POD) * 100;
        // Slowly decay toward base load (5% per tick)
        if (region.load > baseLoad) {
            region.load = Math.max(baseLoad, region.load - 5);
        } else {
            region.load = Math.min(100, baseLoad + Math.random() * 10);
        }

        region.pods.forEach(p => {
            p.load = region.load + Math.random() * 12 - 6;
            p.load = Math.max(0, Math.min(100, p.load));
        });
        renderPods(r);
    });
    updateUI();
}

// ============================================
// CORRECT REQUEST FLOW
// User → Cloudflare → K8s → Traefik → Pod → Redis
//   HIT: Return to user (fast path)
//   MISS: Kafka → MirrorMaker → Microservices → SQL → Response
// ============================================

function sendRequest(regionId, userId) {
    const region = CONFIG.REGIONS[regionId];
    const userPos = POS.users[userId];
    const clusterPos = POS.clusters[regionId];
    const redisPos = POS.redis[regionId];
    const podPos = POS.pods[regionId];
    const kafkaPos = POS.kafka[regionId];

    state.totalRequests++;

    // STEP 1: User → Cloudflare
    createParticle(userPos.x, userPos.y, POS.cloudflare.x, POS.cloudflare.y, 'request', () => {
        // STEP 2: Cloudflare → K8s Cluster (Traefik entry)
        createParticle(POS.cloudflare.x, POS.cloudflare.y, clusterPos.x, clusterPos.y - 30, 'request', () => {
            // STEP 3: Traefik → Pod
            createParticle(clusterPos.x - 50, clusterPos.y - 30, podPos.x, podPos.y, 'request', () => {
                // STEP 4: Pod → Redis (cache check)
                createParticle(podPos.x, podPos.y, redisPos.x, redisPos.y, 'redis', () => {

                    // Determine cache hit or miss
                    const cacheHit = Math.random() < CONFIG.CACHE_HIT_RATE;

                    if (cacheHit) {
                        // ====== CACHE HIT: Fast return to user ======
                        state.cacheHits++;
                        region.cacheHits++;

                        // Response directly back: Redis → Pod → Cloudflare → User
                        createParticle(redisPos.x, redisPos.y, podPos.x, podPos.y, 'response', () => {
                            createParticle(podPos.x, podPos.y, POS.cloudflare.x, POS.cloudflare.y, 'response', () => {
                                createParticle(POS.cloudflare.x, POS.cloudflare.y, userPos.x, userPos.y, 'response');
                            });
                        });

                    } else {
                        // ====== CACHE MISS: Full path through Kafka and DB ======
                        state.cacheMisses++;

                        // STEP 5: Redis MISS → Pod continues to Kafka
                        createParticle(redisPos.x, redisPos.y, kafkaPos.x, kafkaPos.y, 'kafka', () => {
                            state.kafkaEvents++;
                            const partition = state.kafkaMsgId++ % CONFIG.KAFKA_PARTITIONS;

                            // Assign to random topic category (sorting by type)
                            const topicName = CONFIG.TOPIC_NAMES[Math.floor(Math.random() * CONFIG.TOPIC_NAMES.length)];
                            CONFIG.KAFKA_TOPICS[topicName].count++;
                            flashTopicBox(topicName);
                            logEvent(`📊 Kafka → ${CONFIG.KAFKA_TOPICS[topicName].icon} ${topicName} (P${partition})`, 'kafka');

                            // Add to consumer group lag (FIFO)
                            Object.keys(CONFIG.CONSUMER_GROUPS).forEach(cg => CONFIG.CONSUMER_GROUPS[cg].lag++);

                            // STEP 6: Kafka Regional → MirrorMaker Central
                            createParticle(kafkaPos.x, kafkaPos.y, POS.kafkaCentral.x, POS.kafkaCentral.y, 'kafka', () => {

                                // STEP 7: Central → SQL Servers (multiple for redundancy)
                                if (region.hasDatabase) {
                                    const dbPos = POS.databases[regionId];
                                    createParticle(POS.kafkaCentral.x, POS.kafkaCentral.y, dbPos.x, dbPos.y, 'cdc', () => {
                                        state.cdcSyncs++;
                                        region.dbWrites++;

                                        // STEP 8: Response back to user
                                        sendResponseFromDB(regionId, userId, dbPos);
                                    });
                                } else {
                                    // India (DR) - route to Singapore DB
                                    const sgDb = POS.databases.aws;
                                    createParticle(POS.kafkaCentral.x, POS.kafkaCentral.y, sgDb.x, sgDb.y, 'cdc', () => {
                                        state.cdcSyncs++;
                                        sendResponseFromDB(regionId, userId, sgDb);
                                    });
                                }
                            });
                        });
                    }
                });
            });
        });
    });
}

function sendResponseFromDB(regionId, userId, dbPos) {
    const userPos = POS.users[userId];

    // DB → Cloudflare → User
    createParticle(dbPos.x, dbPos.y, POS.cloudflare.x, POS.cloudflare.y, 'response', () => {
        createParticle(POS.cloudflare.x, POS.cloudflare.y, userPos.x, userPos.y, 'response');
    });
}

// ============================================
// KAFKA CONSUMER GROUPS (FIFO Processing)
// ============================================

function processConsumers() {
    Object.keys(CONFIG.CONSUMER_GROUPS).forEach(cgName => {
        const cg = CONFIG.CONSUMER_GROUPS[cgName];
        if (cg.lag > 0) {
            cg.lag = Math.max(0, cg.lag - 1);
        }
    });
}

// Flash topic box when message is routed
function flashTopicBox(topicName) {
    const boxMap = {
        orders: DOM.topicBoxOrders,
        payments: DOM.topicBoxPayments,
        notifications: DOM.topicBoxNotifications,
        analytics: DOM.topicBoxAnalytics
    };
    const box = boxMap[topicName];
    if (box) {
        box.classList.add('active');
        setTimeout(() => box.classList.remove('active'), 400);
    }
}

// ============================================
// PARTICLES
// ============================================

function createParticle(fromX, fromY, toX, toY, type, onComplete) {
    const particle = document.createElementNS('http://www.w3.org/2000/svg', 'circle');
    particle.setAttribute('class', `particle ${type}`);
    particle.setAttribute('r', type === 'cdc' ? 4 : 3);
    particle.setAttribute('cx', fromX);
    particle.setAttribute('cy', fromY);
    DOM.particles.appendChild(particle);

    const startTime = performance.now();

    function animate(now) {
        const progress = Math.min((now - startTime) / CONFIG.PARTICLE_SPEED, 1);
        particle.setAttribute('cx', fromX + (toX - fromX) * progress);
        particle.setAttribute('cy', fromY + (toY - fromY) * progress);

        if (progress < 1) {
            requestAnimationFrame(animate);
        } else {
            particle.remove();
            if (onComplete) onComplete();
        }
    }
    requestAnimationFrame(animate);
}

// ============================================
// SCALING (HPA)
// ============================================

function checkScaling() {
    if (!state.running) return;

    Object.keys(CONFIG.REGIONS).forEach(r => {
        const region = CONFIG.REGIONS[r];

        // SCALE UP: Deploy new pods when load is high
        if (region.load > CONFIG.SCALE_UP && region.pods.length < region.maxPods) {
            addPod(r);
            const podNum = region.pods.length;
            logEvent(`⬆️ HPA SCALING: ${region.name} deploying Pod #${podNum}`, 'success');
            logEvent(`⚖️ Load Balancer: Distributing traffic across ${podNum} pods`, 'info');

            // Reduce load as new pod takes over
            region.load = Math.max(50, region.load - 15);
        }

        // SCALE DOWN: Remove pods when load is low (with cooldown check)
        if (region.load < CONFIG.SCALE_DOWN && region.pods.length > region.minPods) {
            // Only remove pods that have been alive past the cooldown period
            const now = Date.now();
            const oldestPod = region.pods[region.pods.length - 1]; // Last added = first to remove
            if (oldestPod && (now - oldestPod.createdAt) > CONFIG.POD_COOLDOWN) {
                if (removePod(r)) {
                    logEvent(`⬇️ Scale down: ${region.name} → ${region.pods.length} pods`, 'info');
                }
            }
        }
    });
    updateUI();
}

// ============================================
// UI UPDATE
// ============================================

function updateUI() {
    DOM.statRequests.textContent = state.totalRequests;
    DOM.statKafka.textContent = state.kafkaEvents;
    DOM.statCdc.textContent = state.cdcSyncs;

    updateLoadBar('bd', DOM.loadBd, DOM.loadBdPct);
    updateLoadBar('india', DOM.loadIndia, DOM.loadIndiaPct);
    updateLoadBar('uae', DOM.loadUae, DOM.loadUaePct);
    updateLoadBar('aws', DOM.loadAws, DOM.loadAwsPct);

    // Consumer group lag display
    DOM.cgOrder.textContent = `Lag: ${CONFIG.CONSUMER_GROUPS['order-service'].lag}`;
    DOM.cgAnalytics.textContent = `Lag: ${CONFIG.CONSUMER_GROUPS['payment-service'].lag}`;
    DOM.cgNotify.textContent = `Lag: ${CONFIG.CONSUMER_GROUPS['notification-svc'].lag}`;
    DOM.cgCache.textContent = `Lag: ${CONFIG.CONSUMER_GROUPS['analytics-service'].lag}`;

    // Kafka topic counts - Panel
    DOM.topicOrders.textContent = CONFIG.KAFKA_TOPICS.orders.count;
    DOM.topicPayments.textContent = CONFIG.KAFKA_TOPICS.payments.count;
    DOM.topicNotifications.textContent = CONFIG.KAFKA_TOPICS.notifications.count;
    DOM.topicAnalytics.textContent = CONFIG.KAFKA_TOPICS.analytics.count;

    // Kafka topic counts - SVG visual
    if (DOM.topicSvgOrders) DOM.topicSvgOrders.textContent = `Count: ${CONFIG.KAFKA_TOPICS.orders.count}`;
    if (DOM.topicSvgPayments) DOM.topicSvgPayments.textContent = `Count: ${CONFIG.KAFKA_TOPICS.payments.count}`;
    if (DOM.topicSvgNotifications) DOM.topicSvgNotifications.textContent = `Count: ${CONFIG.KAFKA_TOPICS.notifications.count}`;
    if (DOM.topicSvgAnalytics) DOM.topicSvgAnalytics.textContent = `Count: ${CONFIG.KAFKA_TOPICS.analytics.count}`;

    // DB writes
    DOM.dbBdWrites.textContent = `Writes: ${CONFIG.REGIONS.bd.dbWrites}`;
    DOM.dbUaeWrites.textContent = `Writes: ${CONFIG.REGIONS.uae.dbWrites}`;
    DOM.dbAwsReads.textContent = `Writes: ${CONFIG.REGIONS.aws.dbWrites}`;
}

function updateLoadBar(r, bar, pct) {
    const load = Math.round(CONFIG.REGIONS[r].load);
    bar.style.width = `${load}%`;
    pct.textContent = `${load}%`;
    bar.classList.remove('warning', 'critical');
    if (load >= 70) bar.classList.add('warning');
    if (load >= 90) bar.classList.add('critical');
}

function logEvent(msg, type = 'info') {
    const e = document.createElement('div');
    e.className = `event ${type}`;
    e.textContent = msg;
    DOM.eventsLog.insertBefore(e, DOM.eventsLog.firstChild);
    while (DOM.eventsLog.children.length > 12) DOM.eventsLog.removeChild(DOM.eventsLog.lastChild);
}

// ============================================
// RESIZABLE SIDEBAR (VS Code style)
// ============================================

function initResizableSidebar() {
    const handle = document.getElementById('resize-handle');
    const sidebar = document.getElementById('info-grid');
    if (!handle || !sidebar) return;

    let isDragging = false;

    handle.addEventListener('mousedown', (e) => {
        isDragging = true;
        handle.classList.add('dragging');
        document.body.style.cursor = 'ew-resize';
        document.body.style.userSelect = 'none';
        e.preventDefault();
    });

    document.addEventListener('mousemove', (e) => {
        if (!isDragging) return;
        const containerRect = sidebar.parentElement.getBoundingClientRect();
        const newWidth = containerRect.right - e.clientX;
        // Clamp between min and max
        const clampedWidth = Math.max(120, Math.min(350, newWidth));
        sidebar.style.width = clampedWidth + 'px';
    });

    document.addEventListener('mouseup', () => {
        if (isDragging) {
            isDragging = false;
            handle.classList.remove('dragging');
            document.body.style.cursor = '';
            document.body.style.userSelect = '';
        }
    });
}

// ============================================
// ZOOM CONTROLS
// ============================================

let currentZoom = 1;
const MIN_ZOOM = 0.5;
const MAX_ZOOM = 2;
const ZOOM_STEP = 0.1;

function initZoomControls() {
    const wrapper = document.getElementById('diagram-wrapper');
    const svg = document.getElementById('architecture-svg');
    const zoomIn = document.getElementById('zoom-in');
    const zoomOut = document.getElementById('zoom-out');
    const zoomReset = document.getElementById('zoom-reset');
    const zoomLevel = document.getElementById('zoom-level');

    if (!wrapper || !svg) return;

    function updateZoom(newZoom) {
        currentZoom = Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, newZoom));
        svg.style.transform = `scale(${currentZoom})`;
        if (zoomLevel) zoomLevel.textContent = Math.round(currentZoom * 100) + '%';
    }

    // Button controls
    if (zoomIn) zoomIn.addEventListener('click', () => updateZoom(currentZoom + ZOOM_STEP));
    if (zoomOut) zoomOut.addEventListener('click', () => updateZoom(currentZoom - ZOOM_STEP));
    if (zoomReset) zoomReset.addEventListener('click', () => updateZoom(1));

    // Mouse wheel zoom (Ctrl + scroll)
    wrapper.addEventListener('wheel', (e) => {
        if (e.ctrlKey) {
            e.preventDefault();
            const delta = e.deltaY > 0 ? -ZOOM_STEP : ZOOM_STEP;
            updateZoom(currentZoom + delta);
        }
    }, { passive: false });
}

// ============================================
// INIT
// ============================================

document.addEventListener('DOMContentLoaded', () => {
    init();
    initResizableSidebar();
    initZoomControls();
});
