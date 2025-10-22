const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const mysql = require('mysql2/promise');
const cors = require('cors');
require('dotenv').config();

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Middleware
app.use(cors());
app.use(express.json());

// Database connection pool
const pool = mysql.createPool({
    host: process.env.DB_HOST || 'mysql-thazh-social.alwaysdata.net',
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
    database: process.env.DB_NAME || 'thazh-social_dtest',
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0
});

// Store connected clients
const clients = new Map(); // userId -> Set of WebSocket connections
const userSockets = new Map(); // ws -> userId

// Health check endpoint
app.get('/health', (req, res) => {
    res.json({ 
        status: 'ok', 
        connections: clients.size,
        timestamp: new Date().toISOString()
    });
});

// Get online users
app.get('/api/online-users', async (req, res) => {
    try {
        const onlineUsers = Array.from(clients.keys());
        res.json({ success: true, users: onlineUsers });
    } catch (error) {
        res.status(500).json({ success: false, message: error.message });
    }
});

// WebSocket connection handler
wss.on('connection', (ws) => {
    console.log('New WebSocket connection');
    
    let userId = null;
    let heartbeatInterval = null;

    // Setup heartbeat
    ws.isAlive = true;
    ws.on('pong', () => {
        ws.isAlive = true;
    });

    ws.on('message', async (message) => {
        try {
            const data = JSON.parse(message);
            
            switch (data.type) {
                case 'auth':
                    await handleAuth(ws, data);
                    break;
                    
                case 'message':
                    await handleMessage(ws, data);
                    break;
                    
                case 'group_message':
                    await handleGroupMessage(ws, data);
                    break;
                    
                case 'typing':
                    await handleTyping(ws, data);
                    break;
                    
                case 'read':
                    await handleRead(ws, data);
                    break;
                    
                case 'group_read':
                    await handleGroupRead(ws, data);
                    break;
                    
                case 'ping':
                    ws.send(JSON.stringify({ type: 'pong' }));
                    break;
                    
                default:
                    console.log('Unknown message type:', data.type);
            }
        } catch (error) {
            console.error('Error handling message:', error);
            ws.send(JSON.stringify({ 
                type: 'error', 
                message: 'Invalid message format' 
            }));
        }
    });

    ws.on('close', async () => {
        console.log('WebSocket connection closed');
        
        if (userId) {
            // Remove from clients map
            const userConnections = clients.get(userId);
            if (userConnections) {
                userConnections.delete(ws);
                if (userConnections.size === 0) {
                    clients.delete(userId);
                    
                    // Update database
                    try {
                        await pool.query(
                            'UPDATE user_online_status SET is_online = FALSE, last_seen = NOW() WHERE user_id = ?',
                            [userId]
                        );
                        
                        // Notify others
                        broadcastToConversationPartners(userId, {
                            type: 'user_offline',
                            user_id: userId
                        });
                    } catch (error) {
                        console.error('Error updating offline status:', error);
                    }
                }
            }
            
            userSockets.delete(ws);
        }
        
        if (heartbeatInterval) {
            clearInterval(heartbeatInterval);
        }
    });

    ws.on('error', (error) => {
        console.error('WebSocket error:', error);
    });

    // Authentication handler
    async function handleAuth(ws, data) {
        try {
            const { token } = data;
            
            if (!token) {
                ws.send(JSON.stringify({ 
                    type: 'auth_error', 
                    message: 'Token required' 
                }));
                return;
            }

            // Verify token
            const [rows] = await pool.query(
                'SELECT user_id FROM api_tokens WHERE token = ? AND (expires_at IS NULL OR expires_at > NOW())',
                [token]
            );

            if (rows.length === 0) {
                ws.send(JSON.stringify({ 
                    type: 'auth_error', 
                    message: 'Invalid token' 
                }));
                ws.close();
                return;
            }

            userId = rows[0].user_id;
            userSockets.set(ws, userId);

            // Add to clients map
            if (!clients.has(userId)) {
                clients.set(userId, new Set());
            }
            clients.get(userId).add(ws);

            // Update online status
            await pool.query(
                `INSERT INTO user_online_status (user_id, is_online, last_seen, last_activity)
                 VALUES (?, TRUE, NOW(), NOW())
                 ON DUPLICATE KEY UPDATE is_online = TRUE, last_activity = NOW()`,
                [userId]
            );

            // Send auth success
            ws.send(JSON.stringify({ 
                type: 'auth_success', 
                user_id: userId 
            }));

            // Notify conversation partners
            broadcastToConversationPartners(userId, {
                type: 'user_online',
                user_id: userId
            });

            // Start heartbeat
            heartbeatInterval = setInterval(() => {
                if (ws.isAlive === false) {
                    clearInterval(heartbeatInterval);
                    return ws.terminate();
                }
                
                ws.isAlive = false;
                ws.ping();
            }, 30000);

            console.log(`User ${userId} authenticated`);
        } catch (error) {
            console.error('Auth error:', error);
            ws.send(JSON.stringify({ 
                type: 'auth_error', 
                message: 'Authentication failed' 
            }));
        }
    }

    // Message handler (1-1 chat)
    async function handleMessage(ws, data) {
        const senderId = userSockets.get(ws);
        if (!senderId) {
            ws.send(JSON.stringify({ 
                type: 'error', 
                message: 'Not authenticated' 
            }));
            return;
        }

        const { conversation_id, content, reply_to_message_id, temp_id } = data;

        try {
            // Verify conversation membership
            const [convRows] = await pool.query(
                'SELECT user1_id, user2_id FROM conversations WHERE id = ?',
                [conversation_id]
            );

            if (convRows.length === 0) {
                ws.send(JSON.stringify({ 
                    type: 'error', 
                    message: 'Conversation not found' 
                }));
                return;
            }

            const conv = convRows[0];
            if (conv.user1_id !== senderId && conv.user2_id !== senderId) {
                ws.send(JSON.stringify({ 
                    type: 'error', 
                    message: 'Not a conversation member' 
                }));
                return;
            }

            // Check if blocked
            const recipientId = conv.user1_id === senderId ? conv.user2_id : conv.user1_id;
            const [blockRows] = await pool.query(
                `SELECT id FROM chat_blocks 
                 WHERE (blocker_id = ? AND blocked_id = ?) 
                 OR (blocker_id = ? AND blocked_id = ?)`,
                [senderId, recipientId, recipientId, senderId]
            );

            if (blockRows.length > 0) {
                ws.send(JSON.stringify({ 
                    type: 'error', 
                    message: 'Cannot send message' 
                }));
                return;
            }

            // Insert message
            const [result] = await pool.query(
                `INSERT INTO messages (conversation_id, sender_id, content, reply_to_message_id, created_at)
                 VALUES (?, ?, ?, ?, NOW())`,
                [conversation_id, senderId, content, reply_to_message_id]
            );

            const messageId = result.insertId;

            // Get sender info
            const [senderRows] = await pool.query(
                'SELECT username, full_name, avatar, is_verified FROM users WHERE id = ?',
                [senderId]
            );

            const messageData = {
                type: 'new_message',
                message_id: messageId,
                conversation_id: conversation_id,
                sender_id: senderId,
                sender: senderRows[0],
                content: content,
                reply_to_message_id: reply_to_message_id,
                created_at: new Date().toISOString(),
                temp_id: temp_id
            };

            // Send to recipient
            sendToUser(recipientId, messageData);

            // Send confirmation to sender
            ws.send(JSON.stringify({
                type: 'message_sent',
                message_id: messageId,
                temp_id: temp_id,
                conversation_id: conversation_id
            }));

            console.log(`Message ${messageId} sent from ${senderId} to ${recipientId}`);
        } catch (error) {
            console.error('Error handling message:', error);
            ws.send(JSON.stringify({ 
                type: 'error', 
                message: 'Failed to send message' 
            }));
        }
    }

    // Group message handler
    async function handleGroupMessage(ws, data) {
        const senderId = userSockets.get(ws);
        if (!senderId) return;

        const { group_id, content, reply_to_message_id, temp_id } = data;

        try {
            // Verify membership
            const [memberRows] = await pool.query(
                'SELECT id FROM group_members WHERE group_id = ? AND user_id = ? AND left_at IS NULL',
                [group_id, senderId]
            );

            if (memberRows.length === 0) {
                ws.send(JSON.stringify({ 
                    type: 'error', 
                    message: 'Not a group member' 
                }));
                return;
            }

            // Insert message
            const [result] = await pool.query(
                `INSERT INTO group_messages (group_id, sender_id, content, reply_to_message_id, created_at)
                 VALUES (?, ?, ?, ?, NOW())`,
                [group_id, senderId, content, reply_to_message_id]
            );

            const messageId = result.insertId;

            // Get sender info
            const [senderRows] = await pool.query(
                'SELECT username, full_name, avatar, is_verified FROM users WHERE id = ?',
                [senderId]
            );

            // Get all group members
            const [members] = await pool.query(
                'SELECT user_id FROM group_members WHERE group_id = ? AND left_at IS NULL',
                [group_id]
            );

            const messageData = {
                type: 'new_group_message',
                message_id: messageId,
                group_id: group_id,
                sender_id: senderId,
                sender: senderRows[0],
                content: content,
                reply_to_message_id: reply_to_message_id,
                created_at: new Date().toISOString(),
                temp_id: temp_id
            };

            // Broadcast to all members except sender
            members.forEach(member => {
                if (member.user_id !== senderId) {
                    sendToUser(member.user_id, messageData);
                }
            });

            // Send confirmation to sender
            ws.send(JSON.stringify({
                type: 'group_message_sent',
                message_id: messageId,
                temp_id: temp_id,
                group_id: group_id
            }));

            console.log(`Group message ${messageId} sent in group ${group_id}`);
        } catch (error) {
            console.error('Error handling group message:', error);
            ws.send(JSON.stringify({ 
                type: 'error', 
                message: 'Failed to send group message' 
            }));
        }
    }

    // Typing indicator handler
    async function handleTyping(ws, data) {
        const userId = userSockets.get(ws);
        if (!userId) return;

        const { conversation_id, is_typing } = data;

        try {
            // Get recipient
            const [rows] = await pool.query(
                'SELECT user1_id, user2_id FROM conversations WHERE id = ?',
                [conversation_id]
            );

            if (rows.length === 0) return;

            const conv = rows[0];
            const recipientId = conv.user1_id === userId ? conv.user2_id : conv.user1_id;

            sendToUser(recipientId, {
                type: 'typing',
                conversation_id: conversation_id,
                user_id: userId,
                is_typing: is_typing
            });
        } catch (error) {
            console.error('Error handling typing:', error);
        }
    }

    // Read receipt handler
    async function handleRead(ws, data) {
        const userId = userSockets.get(ws);
        if (!userId) return;

        const { message_id, conversation_id } = data;

        try {
            // Mark as read
            await pool.query(
                'INSERT IGNORE INTO message_reads (message_id, user_id, read_at) VALUES (?, ?, NOW())',
                [message_id, userId]
            );

            // Get sender
            const [rows] = await pool.query(
                'SELECT sender_id FROM messages WHERE id = ?',
                [message_id]
            );

            if (rows.length > 0) {
                sendToUser(rows[0].sender_id, {
                    type: 'message_read',
                    message_id: message_id,
                    conversation_id: conversation_id,
                    reader_id: userId
                });
            }
        } catch (error) {
            console.error('Error handling read:', error);
        }
    }

    // Group read handler
    async function handleGroupRead(ws, data) {
        const userId = userSockets.get(ws);
        if (!userId) return;

        const { group_id, last_message_id } = data;

        try {
            await pool.query(
                `INSERT INTO group_message_reads (group_id, user_id, last_read_message_id, last_read_at)
                 VALUES (?, ?, ?, NOW())
                 ON DUPLICATE KEY UPDATE 
                     last_read_message_id = GREATEST(last_read_message_id, ?),
                     last_read_at = NOW()`,
                [group_id, userId, last_message_id, last_message_id]
            );
        } catch (error) {
            console.error('Error handling group read:', error);
        }
    }
});

// Helper functions
function sendToUser(userId, data) {
    const userConnections = clients.get(userId);
    if (userConnections) {
        userConnections.forEach(ws => {
            if (ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify(data));
            }
        });
    }
}

async function broadcastToConversationPartners(userId, data) {
    try {
        // Get all conversation partners
        const [rows] = await pool.query(
            `SELECT DISTINCT 
                CASE 
                    WHEN user1_id = ? THEN user2_id 
                    ELSE user1_id 
                END as partner_id
             FROM conversations 
             WHERE user1_id = ? OR user2_id = ?`,
            [userId, userId, userId]
        );

        rows.forEach(row => {
            sendToUser(row.partner_id, data);
        });
    } catch (error) {
        console.error('Error broadcasting to partners:', error);
    }
}

// Heartbeat check for all connections
setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
    });
}, 30000);

// Start server
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`WebSocket server running on port ${PORT}`);
    console.log(`Health check: http://localhost:${PORT}/health`);
});

// Graceful shutdown
process.on('SIGTERM', () => {
    console.log('SIGTERM signal received: closing HTTP server');
    server.close(() => {
        console.log('HTTP server closed');
        pool.end();
        process.exit(0);
    });
});