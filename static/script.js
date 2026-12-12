const socket = io();
let messageChart;
let network;
let nodes;
let edges;
let topicFilter = 'all';
let messageCount = 0;
let pinnedNodes = new Set();
const MAX_GRAPH_NODES = 150;
const edgePulseTimers = new Map();
const nodePulseTimers = new Map();
const nodeMetaMap = new Map();
const brokerSessionMeta = {
    totalMessages: 0,
    lastTimestamp: null,
    lastBrokerName: null,
    lastRate: 0,
};
let inspectedNodeId = null;
let inspectorRawMode = false;
let inspectorAgeInterval = null;
let debugBarInterval = null;

// ============================================================
// Alpine.js global store for shared state
// ============================================================
document.addEventListener('alpine:init', () => {
    Alpine.store('mqtt', {
        connected: false,
        selectedTopic: 'all',
        messageCount: 0,
    });
});

// ============================================================
// Alpine.js root app component (bound to <body>)
// ============================================================
function mqttuiApp() {
    return {
        sidebarOpen: true,
        activeTab: 'dashboard',
        alertsLoaded: false,
        rulesLoaded: false,
        analyticsLoaded: false,
        pluginsLoaded: false,
        brokersLoaded: false,
        init() {
            // Initialize Chart.js and Vis.js network
            initChart();
            initNetwork();
            setInterval(updateChart, 1000);
            initDebugBar();
            trackClientPerformance();

            // Load existing topics from API
            loadTopicsFromAPI();
            setInterval(loadTopicsFromAPI, 30000);

            // Setup advanced search UI
            setupAdvancedSearchHandlers();

            // Track Socket.IO connection state
            socket.on('connect', () => {
                if (window.Alpine && Alpine.store('mqtt')) {
                    Alpine.store('mqtt').connected = true;
                }
                if (inspectedNodeId === 'broker') renderNodeInspector();
            });
            socket.on('disconnect', () => {
                if (window.Alpine && Alpine.store('mqtt')) {
                    Alpine.store('mqtt').connected = false;
                }
                if (inspectedNodeId === 'broker') renderNodeInspector();
            });

            // Handle batch messages from server (100ms batched)
            socket.on('mqtt_messages_batch', (batch) => {
                batch.forEach(msg => {
                    window.dispatchEvent(new CustomEvent('mqtt-message', { detail: msg }));
                    Alpine.store('mqtt').messageCount++;
                    messageCount++;
                    updateNetwork(msg);
                    updateTopicFilter(msg.topic);
                });
            });

            // Fallback for single messages (backward compat)
            socket.on('mqtt_message', (data) => {
                window.dispatchEvent(new CustomEvent('mqtt-message', { detail: data }));
                Alpine.store('mqtt').messageCount++;
                messageCount++;
                updateMessageList(data);
                updateNetwork(data);
                updateTopicFilter(data.topic);
            });
        },
        setTab(tab) {
            this.activeTab = tab;
            window.dispatchEvent(new CustomEvent('tab-changed', { detail: tab }));
            if (tab === 'dashboard') {
                requestAnimationFrame(() => resizeNetworkCanvas());
            }
        },
        toggleSidebar() {
            this.sidebarOpen = !this.sidebarOpen;
            // Toggle body class for CSS max-width adjustment
            if (this.sidebarOpen) {
                document.body.classList.remove('sidebar-hidden');
            } else {
                document.body.classList.add('sidebar-hidden');
            }
            // Keep vis-network canvas strictly within its container after layout transition
            requestAnimationFrame(() => resizeNetworkCanvas());
            setTimeout(() => resizeNetworkCanvas(), 320);
        },
    };
}

// ============================================================
// Alpine.js message list component
// ============================================================
function messageListComponent() {
    return {
        messages: [],
        favorites: [],
        init() {
            this.loadMessages();
            this.loadFavorites();
            window.addEventListener('mqtt-message', (e) => {
                const msg = e.detail;
                const topicFilter = Alpine.store('mqtt').selectedTopic;
                const brokerEl = document.getElementById('broker-filter');
                const brokerFilter = brokerEl ? brokerEl.value : 'all';
                const topicMatch = topicFilter === 'all' || msg.topic === topicFilter;
                const brokerMatch = brokerFilter === 'all' || String(msg.broker_id) === brokerFilter;
                if (topicMatch && brokerMatch) {
                    this.messages.unshift(msg);
                    if (this.messages.length > 100) this.messages.pop();
                }
            });
        },
        async loadMessages(extraFilters = {}) {
            const params = new URLSearchParams({ limit: '50' });
            const topic = Alpine.store('mqtt').selectedTopic;
            if (topic && topic !== 'all') params.append('topic', topic);
            // Apply extra filters (from Advanced Search)
            Object.entries(extraFilters).forEach(([key, value]) => {
                if (value) params.append(key, value);
            });
            try {
                const resp = await fetch(`/api/v1/messages?${params}`);
                const data = await resp.json();
                const payload = data.data || data;
                this.messages = payload.messages || [];
            } catch (e) {
                console.error('Error loading messages:', e);
            }
        },
        showFavoritesOnly: false,
        get filteredMessages() {
            if (!this.showFavoritesOnly) return this.messages;
            return this.messages.filter(m => this.favorites.includes(m.topic));
        },
        async loadFavorites() {
            try {
                const resp = await fetch('/api/v1/topics/favorites');
                const data = await resp.json();
                if (data.status === 'success') {
                    this.favorites = data.data.favorites.map(f => f.topic);
                }
            } catch (e) {
                console.error('Error loading favorites:', e);
            }
        },
        isFavorite(topic) {
            return this.favorites.includes(topic);
        },
        async toggleFavorite(topic) {
            try {
                const resp = await fetch(`/api/v1/topics/${encodeURIComponent(topic)}/bookmark`, {
                    method: 'POST',
                });
                const data = await resp.json();
                if (data.status === 'success') {
                    if (data.data.bookmarked) {
                        this.favorites.push(topic);
                    } else {
                        this.favorites = this.favorites.filter(t => t !== topic);
                    }
                }
            } catch (e) {
                console.error('Error toggling favorite:', e);
            }
        },
        formatPayload(payload) {
            try { return JSON.stringify(JSON.parse(payload), null, 2); }
            catch { return payload; }
        },
        formatTime(ts) {
            const d = parseUtcTimestamp(ts);
            return d ? d.toLocaleTimeString() : '';
        },
    };
}

// ============================================================
// Alpine.js stats component
// ============================================================
function statsComponent() {
    return {
        connections: 0,
        topics: 0,
        messageTotal: 0,
        init() {
            this.fetchStats();
            setInterval(() => this.fetchStats(), 5000);
        },
        async fetchStats() {
            try {
                const resp = await fetch('/stats');
                const data = await resp.json();
                this.connections = data.connection_count;
                this.topics = data.topic_count;
                this.messageTotal = data.message_count;
            } catch (e) {
                console.error('Error fetching stats:', e);
            }
        },
    };
}

// ============================================================
// Alpine.js publish component
// ============================================================
function publishComponent() {
    return {
        topic: '',
        message: '',
        async submit() {
            await fetch('/publish', {
                method: 'POST',
                headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
                body: `topic=${encodeURIComponent(this.topic)}&message=${encodeURIComponent(this.message)}`
            });
            this.topic = '';
            this.message = '';
        },
    };
}

// ============================================================
// Chart.js (kept as-is per plan)
// ============================================================
function initChart() {
    if (messageChart) return;
    const canvas = document.getElementById('messageChart');
    if (!canvas) return;
    const ctx = canvas.getContext('2d');

    // Create gradient fill
    const gradient = ctx.createLinearGradient(0, 0, 0, canvas.parentElement.clientHeight || 160);
    gradient.addColorStop(0, 'rgba(59, 130, 246, 0.3)');
    gradient.addColorStop(1, 'rgba(59, 130, 246, 0.0)');

    // Pre-fill with zeros for smooth start
    const emptyLabels = Array(30).fill('');
    const emptyData = Array(30).fill(0);

    messageChart = new Chart(ctx, {
        type: 'line',
        data: {
            labels: emptyLabels,
            datasets: [{
                label: 'msg/s',
                data: emptyData,
                borderColor: 'rgb(59, 130, 246)',
                backgroundColor: gradient,
                borderWidth: 2,
                fill: true,
                tension: 0.4,
                pointRadius: 0,
                pointHoverRadius: 4,
                pointHoverBackgroundColor: 'rgb(59, 130, 246)',
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: { duration: 300 },
            interaction: { intersect: false, mode: 'index' },
            scales: {
                y: {
                    beginAtZero: true,
                    grid: { color: 'rgba(75, 85, 99, 0.3)', drawBorder: false },
                    ticks: {
                        color: 'rgb(156, 163, 175)',
                        font: { size: 10 },
                        maxTicksLimit: 4,
                        callback: v => Number.isInteger(v) ? v : '',
                    },
                    border: { display: false },
                },
                x: {
                    display: false,
                }
            },
            plugins: {
                legend: { display: false },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.9)',
                    titleColor: 'rgb(156, 163, 175)',
                    bodyColor: 'rgb(59, 130, 246)',
                    bodyFont: { weight: 'bold', size: 14 },
                    padding: 8,
                    displayColors: false,
                    callbacks: {
                        title: (items) => items[0]?.label || '',
                        label: (item) => `${item.raw} msg/s`,
                    }
                }
            }
        }
    });
}

function updateChart() {
    if (!messageChart) return;
    const now = new Date();
    const timeLabel = now.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });

    messageChart.data.labels.push(timeLabel);
    messageChart.data.datasets[0].data.push(messageCount);

    if (messageChart.data.labels.length > 30) {
        messageChart.data.labels.shift();
        messageChart.data.datasets[0].data.shift();
    }

    // Update the big rate number and broker inspector rate
    brokerSessionMeta.lastRate = messageCount;
    const rateDisplay = document.getElementById('rate-display');
    if (rateDisplay) rateDisplay.textContent = messageCount;

    messageChart.update('none'); // skip animation for smoother feel at 1s interval
    messageCount = 0;

    if (inspectedNodeId === 'broker') {
        updateInspectorLiveTimers();
    }
}

// ============================================================
// Vis.js network
// ============================================================
const NETWORK_PHYSICS_OPTIONS = {
    enabled: true,
    stabilization: {
        enabled: true,
        iterations: 150,
        updateInterval: 25,
        fit: false
    },
    barnesHut: {
        gravitationalConstant: -8000,
        centralGravity: 0.3,
        springLength: 200,
        springConstant: 0.04,
        damping: 0.09,
        avoidOverlap: 0.1
    }
};

function createBrokerNode() {
    return {
        id: 'broker',
        label: 'MQTT Broker',
        shape: 'hexagon',
        color: '#FFA500',
        originalColor: '#FFA500',
        size: 30,
        baseSize: 30
    };
}

function resizeNetworkCanvas() {
    if (!network) return;
    network.setSize('100%', '100%');
    network.redraw();
}

function safeFitNetwork(animate = true) {
    if (!network || !nodes) return;
    if (window.autoFitTimeout) {
        clearTimeout(window.autoFitTimeout);
        window.autoFitTimeout = null;
    }

    const animOpts = animate ? { duration: 500, easingFunction: 'easeInOutQuad' } : false;

    // Avoid vis-network division-by-zero / Infinity scale when fitting <= 1 node
    if (nodes.length <= 1) {
        network.moveTo({
            position: { x: 0, y: 0 },
            scale: 1.0,
            animation: animOpts
        });
    } else {
        network.fit({
            animation: animOpts
        });
    }
}

function togglePinNode(nodeId) {
    const node = nodes.get(nodeId);
    if (!node) return;
    if (pinnedNodes.has(nodeId)) {
        pinnedNodes.delete(nodeId);
        nodes.update({
            id: nodeId,
            fixed: { x: false, y: false },
            color: node.originalColor || (nodeId === 'broker' ? '#FFA500' : '#97C2FC')
        });
    } else {
        pinnedNodes.add(nodeId);
        nodes.update({
            id: nodeId,
            fixed: { x: true, y: true },
            originalColor: node.originalColor || node.color || (nodeId === 'broker' ? '#FFA500' : '#97C2FC'),
            color: '#FF6B6B'
        });
    }
}

function initNetwork() {
    if (network) return; // Already initialized
    nodes = new vis.DataSet([createBrokerNode()]);
    edges = new vis.DataSet();

    const container = document.getElementById('network-visualization');
    if (!container) return;
    const data = { nodes, edges };
    const options = {
        physics: NETWORK_PHYSICS_OPTIONS,
        nodes: {
            font: { color: '#FFFFFF', size: 14 },
            borderWidth: 2,
            shadow: true,
            margin: 10
        },
        edges: {
            width: 2,
            color: { inherit: 'from' },
            smooth: { type: 'continuous' },
            arrows: { to: { enabled: true, scaleFactor: 0.5 } }
        },
        interaction: {
            dragNodes: true,
            dragView: true,
            zoomView: true
        },
        layout: {
            improvedLayout: true,
            clusterThreshold: 150
        }
    };

    network = new vis.Network(container, data, options);

    // Auto-fit network safely after stabilization
    network.on('stabilizationIterationsDone', function() {
        safeFitNetwork(true);
    });

    // Single click: inspect node or close inspector on empty background
    network.on('click', function(params) {
        if (params.nodes.length > 0) {
            openNodeInspector(params.nodes[0]);
        } else {
            closeNodeInspector();
        }
    });

    // Double-click to pin/unpin nodes
    network.on('doubleClick', function(params) {
        if (params.nodes.length > 0) {
            togglePinNode(params.nodes[0]);
        }
    });

    // Right-click context menu for pinning
    network.on('oncontext', function(params) {
        params.event.preventDefault();
        if (params.nodes.length > 0) {
            const nodeId = params.nodes[0];
            const node = nodes.get(nodeId);
            if (!node) return;
            const action = pinnedNodes.has(nodeId) ? 'Unpin' : 'Pin';
            if (confirm(`${action} node "${node.label}"?`)) {
                togglePinNode(nodeId);
            }
        }
    });
}

function updateNetwork(message) {
    if (!nodes || !edges || !network) {
        return;
    }

    const topicParts = message.topic.split('/').filter(p => p.length > 0);
    if (topicParts.length === 0) return;

    let parentId = 'broker';
    let addedNewNode = false;
    const pathEdgeIds = [];

    for (let index = 0; index < topicParts.length; index++) {
        const part = topicParts[index];
        const nodeId = topicParts.slice(0, index + 1).join('/');
        if (!nodes.get(nodeId)) {
            if (nodes.length >= MAX_GRAPH_NODES) {
                break;
            }
            const color = getRandomColor();
            const baseSize = Math.max(10, 20 - index * 2);
            nodes.add({
                id: nodeId,
                label: part,
                color: color,
                originalColor: color,
                shape: 'dot',
                size: baseSize,
                baseSize: baseSize
            });
            addedNewNode = true;
        }
        if (parentId !== nodeId) {
            const edgeId = `${parentId}-${nodeId}`;
            if (!edges.get(edgeId)) {
                edges.add({ id: edgeId, from: parentId, to: nodeId });
            }
            pathEdgeIds.push(edgeId);
        }
        parentId = nodeId;
    }

    if (addedNewNode) {
        clearTimeout(window.autoFitTimeout);
        window.autoFitTimeout = setTimeout(() => {
            safeFitNetwork(true);
        }, 1200);
    }

    // Animate only the edges along this message's topic path
    pathEdgeIds.forEach(edgeId => {
        if (!edges.get(edgeId)) return;
        edges.update({ id: edgeId, color: { color: '#00ff00' }, width: 4 });
        if (edgePulseTimers.has(edgeId)) {
            clearTimeout(edgePulseTimers.get(edgeId));
        }
        edgePulseTimers.set(edgeId, setTimeout(() => {
            edgePulseTimers.delete(edgeId);
            if (edges && edges.get(edgeId)) {
                edges.update({ id: edgeId, color: { inherit: 'from' }, width: 2 });
            }
        }, 800));
    });

    // Pulse the final topic node without permanently accumulating size
    const finalNodeId = parentId;
    const finalNode = nodes.get(finalNodeId);
    if (finalNode && finalNodeId !== 'broker') {
        const baseSize = finalNode.baseSize || finalNode.size || 14;
        nodes.update({ id: finalNodeId, size: baseSize + 5 });
        if (nodePulseTimers.has(finalNodeId)) {
            clearTimeout(nodePulseTimers.get(finalNodeId));
        }
        nodePulseTimers.set(finalNodeId, setTimeout(() => {
            nodePulseTimers.delete(finalNodeId);
            if (nodes && nodes.get(finalNodeId)) {
                nodes.update({ id: finalNodeId, size: baseSize });
            }
        }, 800));
    }

    // Record client-side metadata for the Node Inspector (0 backend queries)
    recordNodeMetadata(message, topicParts);
}

function clearNetworkGraph() {
    if (!network || !nodes || !edges) return;

    if (window.autoFitTimeout) {
        clearTimeout(window.autoFitTimeout);
        window.autoFitTimeout = null;
    }
    edgePulseTimers.forEach(t => clearTimeout(t));
    edgePulseTimers.clear();
    nodePulseTimers.forEach(t => clearTimeout(t));
    nodePulseTimers.clear();

    network.stopSimulation();
    network.unselectAll();
    pinnedNodes.clear();

    // Clear in-memory Node Inspector cache and close panel
    nodeMetaMap.clear();
    brokerSessionMeta.totalMessages = 0;
    brokerSessionMeta.lastTimestamp = null;
    brokerSessionMeta.lastBrokerName = null;
    closeNodeInspector();

    edges.clear();
    nodes.clear();
    nodes.add(createBrokerNode());

    safeFitNetwork(false);
}

// ============================================================
// Client-side Node Inspector (100% in-memory, 0 backend queries)
// ============================================================
function escapeHtml(value) {
    return String(value == null ? '' : value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function isPlainObject(val) {
    return val !== null && typeof val === 'object' && !Array.isArray(val);
}

function tryParseJsonObject(payload) {
    if (isPlainObject(payload)) return payload;
    if (typeof payload !== 'string') return null;
    const trimmed = payload.trim();
    if (!trimmed.startsWith('{')) return null;
    try {
        const parsed = JSON.parse(trimmed);
        return isPlainObject(parsed) ? parsed : null;
    } catch {
        return null;
    }
}

function extractDeviceId(parsed) {
    if (!parsed) return null;
    if (parsed.device_id != null && String(parsed.device_id).trim() !== '') {
        return String(parsed.device_id);
    }
    if (parsed.deviceId != null && String(parsed.deviceId).trim() !== '') {
        return String(parsed.deviceId);
    }
    if (isPlainObject(parsed.device) && parsed.device.id != null && String(parsed.device.id).trim() !== '') {
        return String(parsed.device.id);
    }
    return null;
}

function parseUtcTimestamp(ts) {
    if (!ts) return null;
    if (ts instanceof Date) return isNaN(ts.getTime()) ? null : ts;
    if (typeof ts === 'number') {
        const d = new Date(ts);
        return isNaN(d.getTime()) ? null : d;
    }
    let normalized = String(ts).trim();
    if (!normalized) return null;
    // Normalize SQLite "YYYY-MM-DD HH:MM:SS" space separator to ISO "T"
    if (/^\d{4}-\d{2}-\d{2} /.test(normalized)) {
        normalized = normalized.slice(0, 10) + 'T' + normalized.slice(11);
    }
    // Treat naive timestamps (without Z or ±HH:MM offset) as UTC
    if (!/([Zz]|[+-]\d{2}:?\d{2})$/.test(normalized)) {
        normalized += 'Z';
    }
    const d = new Date(normalized);
    return isNaN(d.getTime()) ? null : d;
}

function formatRelativeAge(ts) {
    const d = parseUtcTimestamp(ts);
    if (!d) return 'sin datos';
    const diffSec = Math.max(0, Math.floor((Date.now() - d.getTime()) / 1000));
    if (diffSec < 2) return 'ahora';
    if (diffSec < 60) return `hace ${diffSec}s`;
    const mins = Math.floor(diffSec / 60);
    const secs = diffSec % 60;
    if (mins < 60) return secs > 0 ? `hace ${mins}m ${secs}s` : `hace ${mins}m`;
    const hours = Math.floor(mins / 60);
    const remMins = mins % 60;
    if (hours < 24) return remMins > 0 ? `hace ${hours}h ${remMins}m` : `hace ${hours}h`;
    const days = Math.floor(hours / 24);
    return `hace ${days}d`;
}

function formatTimeWithAge(ts) {
    const d = parseUtcTimestamp(ts);
    if (!d) return 'Sin datos';
    return `${d.toLocaleTimeString()} (${formatRelativeAge(d)})`;
}

function formatCellValue(val) {
    if (val === null || val === undefined) return 'null';
    if (typeof val === 'object') {
        try {
            return JSON.stringify(val);
        } catch {
            return String(val);
        }
    }
    return String(val);
}

function recordNodeMetadata(message, topicParts) {
    const ts = message.timestamp || new Date().toISOString();
    const brokerLabel = message.broker_name || (message.broker_id != null ? `Broker #${message.broker_id}` : null);
    const fullTopic = topicParts.join('/');

    brokerSessionMeta.totalMessages += 1;
    brokerSessionMeta.lastTimestamp = ts;
    if (brokerLabel) brokerSessionMeta.lastBrokerName = brokerLabel;

    const parsedJson = tryParseJsonObject(message.payload);
    const deviceId = extractDeviceId(parsedJson);

    for (let index = 0; index < topicParts.length; index++) {
        const nodeId = topicParts.slice(0, index + 1).join('/');
        // Respect the 150-node graph cap: only track nodes present in the graph
        if (!nodes || !nodes.get(nodeId)) {
            break;
        }
        let entry = nodeMetaMap.get(nodeId);
        if (!entry) {
            if (nodeMetaMap.size >= MAX_GRAPH_NODES) {
                break;
            }
            entry = {
                id: nodeId,
                label: topicParts[index],
                isLeaf: false,
                count: 0,
                lastTimestamp: null,
                lastPayload: null,
                parsedJson: null,
                deviceId: null,
                brokerName: null,
                retain: false,
            };
            nodeMetaMap.set(nodeId, entry);
        }

        entry.count += 1;
        entry.lastTimestamp = ts;
        if (brokerLabel) entry.brokerName = brokerLabel;

        if (index === topicParts.length - 1) {
            entry.isLeaf = true;
            entry.lastPayload = message.payload;
            entry.parsedJson = parsedJson;
            entry.deviceId = deviceId;
            entry.retain = Boolean(message.retain);
        }
    }

    // Live-update inspector if open and affected by this message
    if (inspectedNodeId) {
        const affectsInspected = (
            inspectedNodeId === 'broker' ||
            inspectedNodeId === fullTopic ||
            fullTopic.startsWith(`${inspectedNodeId}/`)
        );
        if (affectsInspected) {
            renderNodeInspector();
        }
    }
}

function getSubtreeLeafEntries(prefixId) {
    const prefix = `${prefixId}/`;
    const leaves = [];
    nodeMetaMap.forEach((entry, key) => {
        if (entry.isLeaf && key.startsWith(prefix)) {
            leaves.push(entry);
        }
    });
    leaves.sort((a, b) => {
        const da = parseUtcTimestamp(a.lastTimestamp);
        const db = parseUtcTimestamp(b.lastTimestamp);
        return (db ? db.getTime() : 0) - (da ? da.getTime() : 0);
    });
    return leaves;
}

function getAllLeafEntries() {
    const leaves = [];
    nodeMetaMap.forEach((entry) => {
        if (entry.isLeaf) leaves.push(entry);
    });
    return leaves;
}

function detectNodeKind(nodeId) {
    if (nodeId === 'broker') return 'broker';
    const subtreeLeaves = getSubtreeLeafEntries(nodeId);
    if (subtreeLeaves.length > 0) return 'branch';
    if (edges && edges.get({ filter: e => e.from === nodeId }).length > 0) {
        return 'branch';
    }
    return 'leaf';
}

function openNodeInspector(nodeId) {
    const panel = document.getElementById('node-inspector');
    if (!panel) return;
    if (inspectedNodeId !== nodeId) {
        inspectorRawMode = false;
    }
    inspectedNodeId = nodeId;
    panel.classList.remove('hidden');
    renderNodeInspector();

    if (!inspectorAgeInterval) {
        inspectorAgeInterval = setInterval(() => {
            if (inspectedNodeId) {
                updateInspectorLiveTimers();
            }
        }, 1000);
    }
}

function updateInspectorLiveTimers() {
    const bodyEl = document.getElementById('node-inspector-body');
    if (!bodyEl) return;
    bodyEl.querySelectorAll('[data-live-ts]').forEach(el => {
        const ts = el.dataset.liveTs;
        const mode = el.dataset.liveMode || 'full';
        el.textContent = mode === 'age' ? formatRelativeAge(ts) : formatTimeWithAge(ts);
    });
    const rateEl = bodyEl.querySelector('[data-live-rate]');
    if (rateEl) {
        rateEl.textContent = `${brokerSessionMeta.lastRate} msg/s`;
    }
}

function closeNodeInspector() {
    const panel = document.getElementById('node-inspector');
    if (panel) panel.classList.add('hidden');
    inspectedNodeId = null;
    if (inspectorAgeInterval) {
        clearInterval(inspectorAgeInterval);
        inspectorAgeInterval = null;
    }
}

function copyTextToClipboard(text, buttonEl) {
    const onDone = () => {
        if (!buttonEl) return;
        const original = buttonEl.textContent;
        buttonEl.textContent = 'Copiado';
        setTimeout(() => {
            if (buttonEl.isConnected) buttonEl.textContent = original;
        }, 1200);
    };

    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(onDone).catch(() => {
            fallbackCopyText(text);
            onDone();
        });
    } else {
        fallbackCopyText(text);
        onDone();
    }
}

function fallbackCopyText(text) {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    try { document.execCommand('copy'); } catch { /* ignore */ }
    document.body.removeChild(ta);
}

function filterMessagesByTopic(topic) {
    updateTopicFilter(topic);
    const topicFilterEl = document.getElementById('topic-filter');
    if (topicFilterEl) {
        topicFilterEl.value = topic;
    }
    topicFilter = topic;
    if (window.Alpine && Alpine.store('mqtt')) {
        Alpine.store('mqtt').selectedTopic = topic;
    }
    loadFilteredMessages();

    // If viewing in fullscreen, exit so the user immediately sees the Messages list
    if (document.fullscreenElement && document.exitFullscreen) {
        document.exitFullscreen().catch(() => {});
    }
}

function renderNodeInspector() {
    if (!inspectedNodeId) return;
    const badgeEl = document.getElementById('node-inspector-badge');
    const titleEl = document.getElementById('node-inspector-title');
    const bodyEl = document.getElementById('node-inspector-body');
    if (!badgeEl || !titleEl || !bodyEl) return;

    const kind = detectNodeKind(inspectedNodeId);
    const prevBodyScroll = bodyEl.scrollTop;
    const prevLeafScroll = bodyEl.querySelector('.ni-leaf-list')?.scrollTop || 0;
    const prevPreScroll = bodyEl.querySelector('.ni-pre')?.scrollTop || 0;

    if (kind === 'broker') {
        const isConnected = Boolean((window.Alpine && Alpine.store('mqtt')?.connected) || socket.connected);
        const activeTopicsCount = getAllLeafEntries().length;
        const statusHtml = isConnected
            ? '<span class="ni-status-dot ni-status-online"></span>Conectado'
            : '<span class="ni-status-dot ni-status-offline"></span>Desconectado';

        badgeEl.className = 'node-inspector-badge badge-broker';
        badgeEl.textContent = 'Broker';
        titleEl.textContent = brokerSessionMeta.lastBrokerName
            ? `MQTT Broker (${brokerSessionMeta.lastBrokerName})`
            : 'MQTT Broker';

        bodyEl.innerHTML = `
            <div class="ni-grid">
                <div class="ni-stat">
                    <div class="ni-stat-label">Estado</div>
                    <div class="ni-stat-value">${statusHtml}</div>
                </div>
                <div class="ni-stat">
                    <div class="ni-stat-label">Tasa</div>
                    <div class="ni-stat-value" data-live-rate="1">${escapeHtml(brokerSessionMeta.lastRate)} msg/s</div>
                </div>
                <div class="ni-stat">
                    <div class="ni-stat-label">Tópicos activos</div>
                    <div class="ni-stat-value">${escapeHtml(activeTopicsCount)}</div>
                </div>
                <div class="ni-stat">
                    <div class="ni-stat-label">Mensajes sesión</div>
                    <div class="ni-stat-value">${escapeHtml(brokerSessionMeta.totalMessages)}</div>
                </div>
            </div>
            <div class="ni-stat">
                <div class="ni-stat-label">Último mensaje</div>
                <div class="ni-stat-value" data-live-ts="${escapeHtml(brokerSessionMeta.lastTimestamp || '')}" data-live-mode="full">${escapeHtml(formatTimeWithAge(brokerSessionMeta.lastTimestamp))}</div>
            </div>
        `;
        bodyEl.scrollTop = prevBodyScroll;
        return;
    }

    if (kind === 'branch') {
        const meta = nodeMetaMap.get(inspectedNodeId);
        const leaves = getSubtreeLeafEntries(inspectedNodeId);
        const deviceIds = new Set();
        let totalMessages = meta ? meta.count : 0;
        let latestTs = meta ? meta.lastTimestamp : null;

        if (!meta) {
            totalMessages = leaves.reduce((sum, l) => sum + (l.count || 0), 0);
        }
        leaves.forEach(l => {
            if (l.deviceId) deviceIds.add(l.deviceId);
            const ld = parseUtcTimestamp(l.lastTimestamp);
            const cd = parseUtcTimestamp(latestTs);
            if (ld && (!cd || ld.getTime() > cd.getTime())) {
                latestTs = l.lastTimestamp;
            }
        });

        const prefixDisplay = `${inspectedNodeId}/#`;
        badgeEl.className = 'node-inspector-badge badge-branch';
        badgeEl.textContent = 'Rama';
        titleEl.textContent = prefixDisplay;

        const leafItemsHtml = leaves.length > 0
            ? leaves.map(leaf => `
                <button type="button" class="ni-leaf-item" data-action="inspect-leaf" data-topic="${escapeHtml(leaf.id)}">
                    <span class="truncate">${escapeHtml(leaf.id)}</span>
                    <span class="ni-leaf-count">${escapeHtml(leaf.count)}</span>
                </button>
            `).join('')
            : '<div class="text-xs text-gray-400">Sin tópicos hoja activos aún.</div>';

        bodyEl.innerHTML = `
            <div class="ni-topic-box">
                <span class="ni-topic-text">${escapeHtml(prefixDisplay)}</span>
                <button type="button" class="ni-btn" data-action="copy-text" data-copy="${escapeHtml(prefixDisplay)}">Copiar</button>
            </div>
            <div class="ni-grid">
                <div class="ni-stat">
                    <div class="ni-stat-label">Tópicos hoja</div>
                    <div class="ni-stat-value">${escapeHtml(leaves.length)}</div>
                </div>
                <div class="ni-stat">
                    <div class="ni-stat-label">device_id únicos</div>
                    <div class="ni-stat-value">${escapeHtml(deviceIds.size)}</div>
                </div>
                <div class="ni-stat">
                    <div class="ni-stat-label">Mensajes rama</div>
                    <div class="ni-stat-value">${escapeHtml(totalMessages)}</div>
                </div>
                <div class="ni-stat">
                    <div class="ni-stat-label">Último dato</div>
                    <div class="ni-stat-value" data-live-ts="${escapeHtml(latestTs || '')}" data-live-mode="age">${escapeHtml(formatRelativeAge(latestTs))}</div>
                </div>
            </div>
            <div>
                <div class="ni-section-header">
                    <span class="ni-section-title">Tópicos hoja activos (${escapeHtml(leaves.length)})</span>
                </div>
                <div class="ni-leaf-list">${leafItemsHtml}</div>
            </div>
        `;
        bodyEl.scrollTop = prevBodyScroll;
        const leafListEl = bodyEl.querySelector('.ni-leaf-list');
        if (leafListEl) leafListEl.scrollTop = prevLeafScroll;
        return;
    }

    // Leaf (terminal topic)
    const meta = nodeMetaMap.get(inspectedNodeId) || {
        id: inspectedNodeId,
        label: inspectedNodeId.split('/').pop(),
        count: 0,
        lastTimestamp: null,
        lastPayload: null,
        parsedJson: null,
        deviceId: null,
        brokerName: null,
        retain: false,
    };

    badgeEl.className = 'node-inspector-badge badge-leaf';
    badgeEl.textContent = 'Tópico';
    titleEl.textContent = meta.label || inspectedNodeId;

    const metaStats = [
        `<div class="ni-stat"><div class="ni-stat-label">Mensajes</div><div class="ni-stat-value">${escapeHtml(meta.count)}</div></div>`,
        `<div class="ni-stat"><div class="ni-stat-label">Broker</div><div class="ni-stat-value">${escapeHtml(meta.brokerName || 'N/A')}</div></div>`,
    ];
    if (meta.deviceId) {
        metaStats.push(`<div class="ni-stat"><div class="ni-stat-label">device_id</div><div class="ni-stat-value">${escapeHtml(meta.deviceId)}</div></div>`);
    }
    metaStats.push(`<div class="ni-stat"><div class="ni-stat-label">Último dato</div><div class="ni-stat-value" data-live-ts="${escapeHtml(meta.lastTimestamp || '')}" data-live-mode="full">${escapeHtml(formatTimeWithAge(meta.lastTimestamp))}</div></div>`);

    let payloadSectionHtml = '';
    if (meta.parsedJson) {
        const hasTelemetry = isPlainObject(meta.parsedJson.telemetry);
        const tableSource = hasTelemetry ? meta.parsedJson.telemetry : meta.parsedJson;
        const sectionLabel = hasTelemetry ? 'Telemetry' : 'Payload JSON';
        const toggleLabel = inspectorRawMode ? 'Tabla' : 'JSON crudo';

        let payloadBodyHtml;
        if (inspectorRawMode) {
            payloadBodyHtml = `<pre class="ni-pre">${escapeHtml(JSON.stringify(meta.parsedJson, null, 2))}</pre>`;
        } else {
            const entries = Object.entries(tableSource);
            if (entries.length > 0) {
                const rowsHtml = entries.map(([k, v]) => `
                    <tr>
                        <th>${escapeHtml(k)}</th>
                        <td>${escapeHtml(formatCellValue(v))}</td>
                    </tr>
                `).join('');
                payloadBodyHtml = `<table class="ni-kv-table"><tbody>${rowsHtml}</tbody></table>`;
            } else {
                payloadBodyHtml = '<div class="text-xs text-gray-400">Objeto JSON vacío ({})</div>';
            }
        }

        payloadSectionHtml = `
            <div>
                <div class="ni-section-header">
                    <span class="ni-section-title">${escapeHtml(sectionLabel)}</span>
                    <button type="button" class="ni-btn" data-action="toggle-raw">${escapeHtml(toggleLabel)}</button>
                </div>
                ${payloadBodyHtml}
            </div>
        `;
    } else if (meta.lastPayload !== null && meta.lastPayload !== undefined) {
        payloadSectionHtml = `
            <div>
                <div class="ni-section-header">
                    <span class="ni-section-title">Payload</span>
                </div>
                <pre class="ni-pre">${escapeHtml(meta.lastPayload)}</pre>
            </div>
        `;
    } else {
        payloadSectionHtml = '<div class="text-xs text-gray-400">Sin payload registrado en esta sesión.</div>';
    }

    bodyEl.innerHTML = `
        <div class="ni-topic-box">
            <span class="ni-topic-text">${escapeHtml(inspectedNodeId)}</span>
            <button type="button" class="ni-btn" data-action="copy-text" data-copy="${escapeHtml(inspectedNodeId)}">Copiar</button>
        </div>
        <div class="ni-grid">${metaStats.join('')}</div>
        ${payloadSectionHtml}
        <button type="button" class="ni-btn ni-btn-primary" data-action="filter-topic" data-topic="${escapeHtml(inspectedNodeId)}">
            Filtrar en Messages
        </button>
    `;
    bodyEl.scrollTop = prevBodyScroll;
    const preEl = bodyEl.querySelector('.ni-pre');
    if (preEl) preEl.scrollTop = prevPreScroll;
}

function setupNodeInspectorHandlers() {
    const closeBtn = document.getElementById('node-inspector-close');
    if (closeBtn) {
        closeBtn.addEventListener('click', () => closeNodeInspector());
    }

    const bodyEl = document.getElementById('node-inspector-body');
    if (bodyEl) {
        bodyEl.addEventListener('click', (e) => {
            const btn = e.target.closest('button[data-action]');
            if (!btn) return;
            const action = btn.dataset.action;
            if (action === 'copy-text') {
                copyTextToClipboard(btn.dataset.copy || '', btn);
            } else if (action === 'toggle-raw') {
                inspectorRawMode = !inspectorRawMode;
                renderNodeInspector();
            } else if (action === 'filter-topic') {
                const topic = btn.dataset.topic;
                if (topic) filterMessagesByTopic(topic);
            } else if (action === 'inspect-leaf') {
                const topic = btn.dataset.topic;
                if (topic) {
                    if (network && nodes && nodes.get(topic)) {
                        network.selectNodes([topic]);
                    }
                    openNodeInspector(topic);
                }
            }
        });
    }

    document.addEventListener('keydown', (e) => {
        if (e.key === 'Escape' && inspectedNodeId && !document.fullscreenElement) {
            closeNodeInspector();
        }
    });

    let resizeTimer = null;
    window.addEventListener('resize', () => {
        clearTimeout(resizeTimer);
        resizeTimer = setTimeout(() => resizeNetworkCanvas(), 80);
    });
    document.addEventListener('fullscreenchange', () => {
        setTimeout(() => resizeNetworkCanvas(), 60);
    });
}

// ============================================================
// Standalone utility functions (kept as-is per plan)
// ============================================================

function getRandomColor() {
    const letters = '0123456789ABCDEF';
    let color = '#';
    for (let i = 0; i < 6; i++) {
        color += letters[Math.floor(Math.random() * 16)];
    }
    return color;
}

// Legacy updateMessageList for backward-compat single-message handler
function updateMessageList(message) {
    // Now handled by Alpine.js messageListComponent via CustomEvent
    // This function is kept for any non-Alpine fallback paths
}

function updateStats() {
    // Stats are now handled by Alpine.js statsComponent — this is a no-op
}

function updateTopicFilter(newTopic) {
    const topicFilterEl = document.getElementById('topic-filter');
    if (topicFilterEl && !Array.from(topicFilterEl.options).some(option => option.value === newTopic)) {
        const option = document.createElement('option');
        option.value = newTopic;
        option.textContent = newTopic;
        topicFilterEl.appendChild(option);
    }
}

function loadTopicsFromAPI() {
    fetch('/api/v1/topics')
        .then(response => response.json())
        .then(envelope => {
            const data = envelope.data || envelope;
            const topicFilterEl = document.getElementById('topic-filter');
            if (!topicFilterEl) return;

            const currentSelection = topicFilterEl.value || (window.Alpine && Alpine.store('mqtt') ? Alpine.store('mqtt').selectedTopic : 'all') || 'all';

            topicFilterEl.innerHTML = '';
            const allOption = document.createElement('option');
            allOption.value = 'all';
            allOption.textContent = 'All Topics';
            topicFilterEl.appendChild(allOption);

            // Sort favorites to top
            const topics = data.topics || [];
            topics.sort((a, b) => {
                if (a.is_favorite && !b.is_favorite) return -1;
                if (!a.is_favorite && b.is_favorite) return 1;
                return 0;
            });

            let hasSelection = currentSelection === 'all';
            topics.forEach(topic => {
                const option = document.createElement('option');
                option.value = topic.topic;
                const star = topic.is_favorite ? '\u2605 ' : '';
                const count = topic.message_count != null ? ` (${topic.message_count})` : '';
                option.textContent = `${star}${topic.topic}${count}`;
                topicFilterEl.appendChild(option);
                if (topic.topic === currentSelection) hasSelection = true;
            });

            if (hasSelection) {
                topicFilterEl.value = currentSelection;
            }
        })
        .catch(error => console.error('Error loading topics:', error));
}

function loadFilteredMessages(customFilters = {}) {
    // Find the Alpine message list component and call loadMessages with filters
    const messageList = document.getElementById('message-list');
    if (!messageList) return;

    // Read topic from dropdown (sync both specific topics and 'all')
    const topicEl = document.getElementById('topic-filter');
    const selectedTopic = topicEl ? topicEl.value : 'all';
    if (window.Alpine && Alpine.store('mqtt')) {
        Alpine.store('mqtt').selectedTopic = selectedTopic;
    }

    // Get the Alpine component on the parent element
    const alpineEl = messageList.closest('[x-data]');
    if (alpineEl && alpineEl._x_dataStack) {
        const component = alpineEl._x_dataStack[0];
        if (component && component.loadMessages) {
            component.loadMessages(customFilters);
            return;
        }
    }

    // Fallback: dispatch event with filters
    window.dispatchEvent(new CustomEvent('apply-filters', { detail: customFilters }));
}

// ============================================================
// Advanced search handlers (kept as-is per plan)
// ============================================================
function setupAdvancedSearchHandlers() {
    const applyBtn = document.getElementById('apply-filters-btn');
    if (applyBtn) {
        applyBtn.addEventListener('click', function() {
            const filters = {
                content: document.getElementById('content-search').value,
                regex_topic: document.getElementById('regex-topic').value,
                json_path: document.getElementById('json-path').value,
                json_value: document.getElementById('json-value').value,
                hours: document.getElementById('time-filter').value
            };

            Object.keys(filters).forEach(key => {
                if (!filters[key]) delete filters[key];
            });

            loadFilteredMessages(filters);
        });
    }

    const clearBtn = document.getElementById('clear-filters-btn');
    if (clearBtn) {
        clearBtn.addEventListener('click', function() {
            const topicFilterEl = document.getElementById('topic-filter');
            if (topicFilterEl) topicFilterEl.value = 'all';
            const contentSearch = document.getElementById('content-search');
            if (contentSearch) contentSearch.value = '';
            const regexTopic = document.getElementById('regex-topic');
            if (regexTopic) regexTopic.value = '';
            const jsonPath = document.getElementById('json-path');
            if (jsonPath) jsonPath.value = '';
            const jsonValue = document.getElementById('json-value');
            if (jsonValue) jsonValue.value = '';
            const timeFilter = document.getElementById('time-filter');
            if (timeFilter) timeFilter.value = '';
            topicFilter = 'all';
            if (window.Alpine && Alpine.store('mqtt')) {
                Alpine.store('mqtt').selectedTopic = 'all';
            }
            loadFilteredMessages();
        });
    }

    loadFilterPresets();

    const loadPresetBtn = document.getElementById('load-preset-btn');
    if (loadPresetBtn) {
        loadPresetBtn.addEventListener('click', function() {
            const presetName = document.getElementById('preset-select').value;
            if (!presetName) {
                alert('Please select a preset to load');
                return;
            }

            fetch(`/api/v1/filter-presets/${encodeURIComponent(presetName)}/use`, {
                method: 'POST'
            })
            .then(response => response.json())
            .then(data => {
                const inner = data.data || data;
                if (data.status === 'success' || inner.filters) {
                    const filters = inner.filters;
                    const contentSearch = document.getElementById('content-search');
                    if (contentSearch) contentSearch.value = filters.content || '';
                    const regexTopic = document.getElementById('regex-topic');
                    if (regexTopic) regexTopic.value = filters.regex_topic || '';
                    const jsonPath = document.getElementById('json-path');
                    if (jsonPath) jsonPath.value = filters.json_path || '';
                    const jsonValue = document.getElementById('json-value');
                    if (jsonValue) jsonValue.value = filters.json_value || '';
                    const timeFilter = document.getElementById('time-filter');
                    if (timeFilter) timeFilter.value = filters.hours || '';

                    if (filters.topic) {
                        const topicFilterEl = document.getElementById('topic-filter');
                        if (topicFilterEl) topicFilterEl.value = filters.topic;
                        topicFilter = filters.topic;
                    }

                    loadFilteredMessages(filters);
                } else {
                    alert('Error loading preset: ' + data.error);
                }
            })
            .catch(error => {
                console.error('Error loading preset:', error);
                alert('Error loading preset');
            });
        });
    }

    const savePresetBtn = document.getElementById('save-preset-btn');
    if (savePresetBtn) {
        savePresetBtn.addEventListener('click', function() {
            const name = prompt('Enter a name for this filter preset:');
            if (!name) return;

            const description = prompt('Enter a description (optional):') || '';

            const filters = {
                content: document.getElementById('content-search').value,
                regex_topic: document.getElementById('regex-topic').value,
                json_path: document.getElementById('json-path').value,
                json_value: document.getElementById('json-value').value,
                hours: document.getElementById('time-filter').value
            };

            if (topicFilter && topicFilter !== 'all') {
                filters.topic = topicFilter;
            }

            Object.keys(filters).forEach(key => {
                if (!filters[key]) delete filters[key];
            });

            if (Object.keys(filters).length === 0) {
                alert('No filters to save');
                return;
            }

            fetch('/api/v1/filter-presets', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    name: name,
                    description: description,
                    filters: filters
                })
            })
            .then(response => response.json())
            .then(data => {
                if (data.status === 'success') {
                    alert('Filter preset saved successfully!');
                    loadFilterPresets();
                } else {
                    alert('Error saving preset: ' + (data.error?.message || data.error));
                }
            })
            .catch(error => {
                console.error('Error saving preset:', error);
                alert('Error saving preset');
            });
        });
    }

    // Fullscreen and clear buttons for network
    const fullscreenBtn = document.getElementById('fullscreen-btn');
    if (fullscreenBtn) {
        fullscreenBtn.addEventListener('click', function() {
            if (document.fullscreenElement && document.exitFullscreen) {
                document.exitFullscreen().catch(() => {});
                return;
            }
            const stageEl = document.getElementById('network-stage') || document.getElementById('network-visualization');
            if (!stageEl) return;
            if (stageEl.requestFullscreen) {
                stageEl.requestFullscreen();
            } else if (stageEl.webkitRequestFullscreen) {
                stageEl.webkitRequestFullscreen();
            } else if (stageEl.msRequestFullscreen) {
                stageEl.msRequestFullscreen();
            }
        });
    }

    const clearNodesBtn = document.getElementById('clear-nodes-btn');
    if (clearNodesBtn) {
        clearNodesBtn.addEventListener('click', function() {
            clearNetworkGraph();
        });
    }

    setupNodeInspectorHandlers();
}

// Topic filter change handler
document.addEventListener('DOMContentLoaded', function() {
    const topicFilterEl = document.getElementById('topic-filter');
    if (topicFilterEl) {
        topicFilterEl.addEventListener('change', function(e) {
            topicFilter = e.target.value;
            if (window.Alpine && Alpine.store('mqtt')) {
                Alpine.store('mqtt').selectedTopic = topicFilter;
            }
            loadFilteredMessages();
        });
    }
});

function loadFilterPresets() {
    fetch('/api/v1/filter-presets')
        .then(response => response.json())
        .then(data => {
            const presetSelect = document.getElementById('preset-select');
            if (!presetSelect) return;

            presetSelect.innerHTML = '<option value="">Select a preset...</option>';

            const presets = (data.data || data).presets || [];
            presets.forEach(preset => {
                const option = document.createElement('option');
                option.value = preset.name;
                option.textContent = `${preset.name}${preset.description ? ' - ' + preset.description : ''}`;
                presetSelect.appendChild(option);
            });
        })
        .catch(error => console.error('Error loading presets:', error));
}

// ============================================================
// Debug bar (kept as-is per plan)
// ============================================================
let debugBar;
let debugBarToggle;

function initDebugBar() {
    if (debugBar) return; // Already initialized
    debugBar = document.createElement('div');
    debugBar.id = 'debug-bar';
    debugBar.style.display = 'none';
    document.body.appendChild(debugBar);

    debugBarToggle = document.createElement('button');
    debugBarToggle.id = 'debug-bar-toggle';
    debugBarToggle.innerHTML = 'Debug';
    debugBarToggle.onclick = toggleDebugBar;
    document.body.appendChild(debugBarToggle);

    const closeButton = document.createElement('button');
    closeButton.id = 'debug-bar-close';
    closeButton.innerHTML = '&times;';
    closeButton.onclick = closeDebugBar;
    debugBar.appendChild(closeButton);
}

function startDebugBarPolling() {
    if (debugBarInterval) return;
    updateDebugBar();
    debugBarInterval = setInterval(updateDebugBar, 2000);
}

function stopDebugBarPolling() {
    if (debugBarInterval) {
        clearInterval(debugBarInterval);
        debugBarInterval = null;
    }
}

function toggleDebugBar() {
    fetch('/toggle-debug-bar', { method: 'POST' })
        .then(response => response.json())
        .then(data => {
            debugBar.style.display = data.enabled ? 'block' : 'none';
            debugBarToggle.classList.toggle('active', data.enabled);
            if (data.enabled) {
                startDebugBarPolling();
            } else {
                stopDebugBarPolling();
            }
        });
}

function closeDebugBar() {
    debugBar.style.display = 'none';
    stopDebugBarPolling();
    fetch('/toggle-debug-bar', { method: 'POST' });
    debugBarToggle.classList.remove('active');
}

function trackClientPerformance() {
    // Delay to ensure timing data is available after full page load
    setTimeout(() => {
        let pageLoadTime = 0;
        let domReadyTime = 0;

        // Prefer modern Navigation Timing API
        const entries = performance.getEntriesByType('navigation');
        if (entries.length > 0) {
            const nav = entries[0];
            pageLoadTime = Math.round(nav.loadEventEnd);
            domReadyTime = Math.round(nav.domContentLoadedEventEnd);
        } else if (performance.timing) {
            // Fallback to deprecated API
            const t = performance.timing;
            pageLoadTime = t.loadEventEnd - t.navigationStart;
            domReadyTime = t.domContentLoadedEventEnd - t.navigationStart;
        }

        if (pageLoadTime > 0) {
            fetch('/record-client-performance', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ pageLoadTime, domReadyTime }),
            });
        }
    }, 2000);
}

function updateDebugBar() {
    fetch('/debug-bar')
        .then(response => response.json())
        .then(data => {
            let content = '<button id="debug-bar-close" onclick="closeDebugBar()">&times;</button>';
            content += '<div class="debug-content">';
            for (const [panelName, panelData] of Object.entries(data)) {
                content += `<div class="debug-panel"><h3>${panelName}</h3><ul>`;
                for (const [key, value] of Object.entries(panelData)) {
                    let displayValue = value;
                    if (typeof value === 'object' && value !== null) {
                        displayValue = '<pre>' + JSON.stringify(value, null, 2) + '</pre>';
                    }
                    content += `<li><strong>${key}:</strong> ${displayValue}</li>`;
                }
                content += '</ul></div>';
            }
            content += '</div>';
            debugBar.innerHTML = content;
        });
}

// ============================================================
// Alpine.js rule form component (create/edit)
// ============================================================
function ruleFormComponent(existing = {}) {
    const condition = existing.condition || {};
    const action = existing.action || {};
    return {
        form: {
            id: existing.id || null,
            name: existing.name || '',
            description: existing.description || '',
            trigger_topic: existing.trigger_topic || '',
            condition_path: condition.path || '',
            condition_op: condition.op || '',
            condition_value: condition.value !== undefined ? String(condition.value) : '',
            action_type: action.type || 'publish',
            action_topic: action.topic || '',
            action_payload: action.payload || '',
            action_url: action.url || '',
            action_template: action.payload_template || '',
            action_severity: action.severity || 'info',
            action_message: action.message || '',
            action_bot_token: action.bot_token || '',
            action_chat_id: action.chat_id || '',
            action_message_template: action.message_template || '',
            action_slack_url: action.webhook_url || '',
            rate_limit_per_min: existing.rate_limit_per_min || 10,
        },
        error: '',
        success: '',
        buildPayload() {
            const payload = {
                name: this.form.name,
                description: this.form.description,
                trigger_topic: this.form.trigger_topic,
                rate_limit_per_min: this.form.rate_limit_per_min,
            };
            // Build condition
            if (this.form.condition_op && this.form.condition_path) {
                const cond = { path: this.form.condition_path, op: this.form.condition_op };
                if (!['exists', 'not_exists'].includes(this.form.condition_op)) {
                    let val = this.form.condition_value;
                    const num = Number(val);
                    if (!isNaN(num) && val.trim() !== '') val = num;
                    cond.value = val;
                }
                payload.condition = cond;
            } else {
                payload.condition = {};
            }
            // Build action
            const act = { type: this.form.action_type };
            if (this.form.action_type === 'publish') {
                act.topic = this.form.action_topic;
                act.payload = this.form.action_payload;
            } else if (this.form.action_type === 'telegram') {
                act.bot_token = this.form.action_bot_token;
                act.chat_id = this.form.action_chat_id;
                if (this.form.action_message_template) act.message_template = this.form.action_message_template;
            } else if (this.form.action_type === 'slack') {
                act.webhook_url = this.form.action_slack_url;
                if (this.form.action_message_template) act.message_template = this.form.action_message_template;
            } else if (this.form.action_type === 'webhook') {
                act.url = this.form.action_url;
                if (this.form.action_template) act.payload_template = this.form.action_template;
            } else if (this.form.action_type === 'log') {
                act.severity = this.form.action_severity;
                act.message = this.form.action_message;
            }
            payload.action = act;
            return payload;
        },
        async submitRule() {
            this.error = '';
            this.success = '';
            const payload = this.buildPayload();
            const url = this.form.id ? `/api/v1/rules/${this.form.id}` : '/api/v1/rules/';
            const method = this.form.id ? 'PUT' : 'POST';
            try {
                const resp = await fetch(url, {
                    method,
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload),
                });
                const data = await resp.json();
                if (data.status === 'success') {
                    this.success = this.form.id ? 'Rule updated' : 'Rule created';
                    // Reload rules list via htmx
                    htmx.ajax('GET', '/partials/rules', { target: '#rules-panel', swap: 'innerHTML' });
                } else {
                    this.error = data.error?.message || 'Unknown error';
                }
            } catch (e) {
                this.error = 'Network error: ' + e.message;
            }
        },
    };
}

// ============================================================
// Alpine.js dry-run test component
// ============================================================
function dryRunComponent(ruleId) {
    return {
        ruleId: ruleId,
        topic: '',
        payload: '',
        result: null,
        error: '',
        async runTest() {
            this.error = '';
            this.result = null;
            let payloadVal = this.payload;
            try { payloadVal = JSON.parse(this.payload); } catch (e) { /* use raw string */ }
            try {
                const resp = await fetch(`/api/v1/rules/${this.ruleId}/test`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ topic: this.topic, payload: payloadVal }),
                });
                const data = await resp.json();
                if (data.status === 'success') {
                    this.result = data.data;
                } else {
                    this.error = data.error?.message || 'Test failed';
                }
            } catch (e) {
                this.error = 'Network error: ' + e.message;
            }
        },
    };
}

// ============================================================
// Broker management component
// ============================================================
function brokersComponent() {
    return {
        brokers: [],
        showForm: false,
        editId: null,
        error: '',
        form: { name: '', host: '', port: 1883, username: '', password: '', mqtt_version: '3.1.1', topics: '#', tls_enabled: false, tls_insecure: false },
        init() {
            this.loadBrokers();
            window.addEventListener('refresh-brokers', () => this.loadBrokers());
        },
        async loadBrokers() {
            try {
                const resp = await fetch('/api/v1/brokers/');
                if (resp.redirected || !resp.ok) return; // Not logged in or error
                const ct = resp.headers.get('content-type') || '';
                if (!ct.includes('json')) return; // Got HTML redirect
                const data = await resp.json();
                this.brokers = (data.data || data).brokers || [];
            } catch (e) { console.error('Error loading brokers:', e); }
        },
        resetForm() {
            this.form = { name: '', host: '', port: 1883, username: '', password: '', mqtt_version: '3.1.1', topics: '#', tls_enabled: false, tls_insecure: false };
            this.editId = null;
            this.showForm = false;
            this.error = '';
        },
        editBroker(broker) {
            this.form = { name: broker.name, host: broker.host, port: broker.port, username: broker.username || '', password: '', mqtt_version: broker.mqtt_version, topics: broker.topics, tls_enabled: broker.tls_enabled, tls_insecure: broker.tls_insecure };
            this.editId = broker.id;
            this.showForm = true;
            this.error = '';
        },
        async saveBroker() {
            this.error = '';
            const url = this.editId ? `/api/v1/brokers/${this.editId}` : '/api/v1/brokers/';
            const method = this.editId ? 'PUT' : 'POST';
            const payload = { ...this.form };
            if (this.editId && !payload.password) {
                delete payload.password;
            }
            try {
                const resp = await fetch(url, { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
                const data = await resp.json().catch(() => null);
                if (!resp.ok && resp.status !== 201) {
                    this.error = data?.error?.message || `Server error (${resp.status})`;
                    return;
                }
                if (data && data.status === 'success') {
                    this.resetForm();
                    await this.loadBrokers();
                    window.dispatchEvent(new CustomEvent('brokers-updated'));
                } else {
                    this.error = data?.error?.message || 'Failed to save broker';
                }
            } catch (e) { this.error = 'Network error: ' + e.message; }
        },
        async deleteBroker(id) {
            this.error = '';
            try {
                const resp = await fetch(`/api/v1/brokers/${id}`, { method: 'DELETE' });
                if (!resp.ok) { this.error = `Failed to delete broker (${resp.status})`; return; }
                await this.loadBrokers();
                window.dispatchEvent(new CustomEvent('brokers-updated'));
            } catch (e) { this.error = 'Error deleting broker: ' + e.message; }
        },
        async connectBroker(id) {
            this.error = '';
            try {
                const resp = await fetch(`/api/v1/brokers/${id}/connect`, { method: 'POST' });
                if (!resp.ok) { this.error = `Failed to connect broker (${resp.status})`; return; }
                setTimeout(() => this.loadBrokers(), 1500);
            } catch (e) { this.error = 'Error connecting broker: ' + e.message; }
        },
        async disconnectBroker(id) {
            this.error = '';
            try {
                const resp = await fetch(`/api/v1/brokers/${id}/disconnect`, { method: 'POST' });
                if (!resp.ok) { this.error = `Failed to disconnect broker (${resp.status})`; return; }
                await this.loadBrokers();
            } catch (e) { this.error = 'Error disconnecting broker: ' + e.message; }
        },
    };
}
