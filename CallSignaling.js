const { Server } = require('socket.io');
const { Socket } = require("socket.io");
const { createAdapter } = require('@socket.io/redis-streams-adapter');
const { createClient } = require('redis');
const err = require('./Errors');
let io;

const ACK_OK = 'ok';

async function init(server, port, redisUrl) {
	const options = {
		transports: ["websocket"],
		connectionStateRecovery: {}
	};

	if (redisUrl) {
		const redisClient = createClient({ url: redisUrl });
		await redisClient.connect();
		options.adapter = createAdapter(redisClient);
	}

	io = new Server(server, options);
	server.listen(port || 3900);

	checkAuth();
	listenEvents();
}
exports.initCallSignaling = init;

function checkAuth() {
	io.use(async (socket, next) => {
		try {
			// Check if authenticated
			const token = socket.handshake.auth.token;
			const installationId = socket.handshake.auth.installationId;
			socket.data.user = await fetchUserForSession(token, installationId);

			// Check if authorized
			socket.data.newCall = await checkAuthorization(socket.data.user.jidUsername, socket.handshake.auth.roomId);

			await disconnectSocketWithSameInstallationIdForUser(socket.data.user, socket.handshake.auth.roomId);

			next();
		} catch (e) {
			console.log(e)
			next(new Parse.Error(err.UNAUTHORIZED, "Unauthorized"));
		}
	});
}

function listenEvents() {
	io.on('connection', async (socket) => {
		const peer = socket.data.user.jidUsername;
		const peerInfo = socket.data.user.info;
		const roomId = socket.handshake.auth.roomId;
		const sessionToken = socket.handshake.auth.token;

		//console.log(`User connected: ${peer} (${socket.data.user.installationId}) to room ${roomId} | socketId: ${socket.id}`);

		if (socket.handshake.auth.start === 'true') {
			if (socket.data.newCall) {
				try {
					const startParams = getStartParams(socket);
					startParams.roomId = roomId;
					await Parse.Cloud.run('RTCStartCall', startParams, {sessionToken: sessionToken});
				} catch(e) {
					console.log(`Call start error: ${e}`)
					socket.disconnect();
				}
			}

			socket.join(peer);
			VMS.addCallEnterEvent(socket.data.user, roomId);
		} else if (socket.handshake.auth.reconnect === 'true') {
			//console.log('>Reconnect:', peer);
			socket.join(peer);
		}

		if (await isUserInCall(socket.data.user, roomId)) {
			await emitToPeerWithRetryOnRemoteSocket(socket, 'remote join');
			return;
		}
		
		if (roomId) {
			socket.join(roomId);
		}
		
		const currentPeers = await fetchPeersInRoom(roomId);
		await updateCurrentPeers(roomId, currentPeers);

		// Tell other clients in the room about new connection
		socket.emitToRoomWithRetry(roomId, io, 'peer connected', peer);

		// Tell all clients which peers are currently connected
		_emitToRoomWithRetry(io, null, roomId, 'peers', currentPeers);
		
		// Tell everyone which peers are currently in the call
		const peersInCall = await fetchPeersInCall(roomId, peer);
		_emitToRoomWithRetry(io, null, roomId, 'peers joined', peersInCall);

		socket.on('ice', ([toPeer, candidate], ack) => {
			//console.log(`ICE: ${peer} -> ${toPeer}`);
			ack(ACK_OK);
			emitToPeerWithRetry(toPeer, io, 'ice', peer, candidate);
		});
		
		socket.on('accept', async ([], ack) => {
			//console.log('ACCEPT:', peer);
			ack(ACK_OK);

			// Be sure not to join the call twice
			if (await isUserInCall(socket.data.user, roomId)) {
				await emitToPeerWithRetryOnRemoteSocket(socket, 'remote join');
				return;
			}

			socket.join(peer);
			const sockets = await fetchSocketsFromSameUser(socket, roomId);
			sockets.forEach(async s => {
				emitToPeerWithRetryOnRemoteSocket(s, 'remote join');
			});
			const peersInCall = await fetchPeersInCall(roomId, peer);
			_emitToRoomWithRetry(io, null, roomId, 'peers joined', peersInCall);
			socket.emitToRoomWithRetry(roomId, io, 'peer joined', peer);
			VMS.addCallEnterEvent(socket.data.user, roomId);
		});

		socket.on('offer', ([toPeer, sdp], ack) => {
			//console.log(`OFFER: ${peer} -> ${toPeer}`);
			ack(ACK_OK);
			emitToPeerWithRetry(toPeer, io, 'offer', peer, sdp);
		});

		socket.on('answer', ([toPeer, sdp], ack) => {
			//console.log(`ANSWER: ${peer} -> ${toPeer}`);
			ack(ACK_OK);
			emitToPeerWithRetry(toPeer, io, 'answer', peer, sdp);
		});

		socket.on('ringing', ([toPeer], ack) => {
			//console.log(`RINGING: ${peer} -> ${toPeer}`);
			ack(ACK_OK);
			emitToPeerWithRetry(toPeer, io, 'ringing', peer);
		});

		socket.on('end', async (reason) => {
			//console.log('END:', peer, '-> *');
			const sockets = await fetchSocketsFromSameUser(socket, roomId);
			sockets.forEach(s => {
				s.emit('remote decline');
			});
			socket.leave(peer);
			socket.to(roomId).emit('end', peer, reason);
		});

		socket.on('join', ([], ack) => {
			ack(ACK_OK);
			socket.emitToRoomWithRetry(roomId, io, 'peer joining', peerInfo);
		});

		socket.on('peer reconnect', ([toPeer], ack) => {
			//console.log(`Reconnecting ${peer} -> ${toPeer}`);
			ack(ACK_OK);
			emitToPeerWithRetry(toPeer, io, 'peer reconnect', peer);
		});

		socket.on('peer reconnect req', ([toPeer], ack) => {
			//console.log(`Reconnecting request ${peer} -> ${toPeer}`);
			ack(ACK_OK);
			emitToPeerWithRetry(toPeer, io, 'peer reconnect req', peer);
		});

		socket.on('join request', async ([toPeer], ack) => {
			ack(ACK_OK);
			try {
				const call = await fetchCall(sessionToken, roomId);
				const allUsersInCallQuery = new Parse.Query(Parse.User);
				allUsersInCallQuery.containedIn('jidUsername', call.get('participantsJids'));
				const allUsersInCall = await allUsersInCallQuery.find({useMasterKey: true});
				const targetParticipant = allUsersInCall.find( user => user.get('jidUsername') === toPeer );
				if (targetParticipant) {
					const user = await VMS.getUser(socket.data.user.username);
					VMS.sendCallStartPush(user, call, 'join', allUsersInCall, [targetParticipant]);
				}
			} catch (e) {
				console.log(e)
			}
		});

		
		socket.on('audio on', ([enabled, toPeers], ack) => {
			ack(ACK_OK);
			if (toPeers) {
				for (const p of toPeers) {
					emitToPeerWithRetry(p, io, 'audio on', peer, enabled);
				}
			} else {
				socket.emitToRoomWithRetry(roomId, io, 'audio on', peer, enabled);
			}
		});

		socket.on('video on', ([enabled, toPeers], ack) => {
			ack(ACK_OK);
			if (toPeers) {
				for (const p of toPeers) {
					emitToPeerWithRetry(p, io, 'video on', peer, enabled);
				}
			} else {
				socket.emitToRoomWithRetry(roomId, io, 'video on', peer, enabled);
			}
		});

		socket.on('request video', ([], ack) => {
			ack(ACK_OK);
			socket.emitToRoomWithRetry(roomId, io, 'request video', peer);
		});

		socket.on('accept video', ([], ack) => {
			ack(ACK_OK);
			socket.emitToRoomWithRetry(roomId, io, 'accept video', peer);
		});

		socket.on('decline video', ([], ack) => {
			ack(ACK_OK);
			socket.emitToRoomWithRetry(roomId, io, 'decline video', peer);
		});

		socket.on('add participants', async ([participantIds], ack) => {
			ack(ACK_OK);
			try {
				const call = await fetchCall(sessionToken, roomId);
				const usersData = await addParticipants(participantIds, call);
				emitParticipants(roomId, VMS.getInfoFromUsers(usersData.allUsers));
				const user = await VMS.getUser(socket.data.user.username);
				VMS.sendCallStartPush(user, call, 'start', usersData.allUsers, usersData.usersToAdd);
			} catch (e) {
				console.log(e)
			}
		});

		socket.on('disconnect', async () => {
			//console.log(`User disconnected: ${peer} (${socket.data.user.installationId}) from room ${roomId} | socketId: ${socket.id}`);
			
			if (await isUserInCall(socket.data.user, roomId) === false) {
				socket.leave(peer);
			}
			const currentPeers = await fetchPeersInRoom(roomId);
			await updateCurrentPeers(roomId, currentPeers);
			//socket.emitToRoomWithRetry(roomId, io, 'end', peer, socket.data.endReason || 'terminated');
			socket.emitToRoomWithRetry(roomId, io, 'peers', currentPeers);
			checkForTermination(roomId);
			VMS.addCallDisconnectedEvent(socket.data.user, roomId);
		});


		try {
			const call = await fetchCall(sessionToken, roomId);
			const jids = call.get('participantsJids');
			const q = new Parse.Query(Parse.User);
			q.containedIn('jidUsername', jids);
			const currentParticipants = await q.find({useMasterKey: true});
			emitParticipants(roomId, VMS.getInfoFromUsers(currentParticipants));
		} catch (e) {
		}
	});
}

async function emitParticipants(roomId, participantsInfo) {
	await _emitToRoomWithRetry(io, null, roomId, 'participants updated', participantsInfo);
}

async function fetchPeersInCall(roomId, me) {
	const usersInCall = await fetchUsersInCall(roomId);
	return usersInCall;
}

async function fetchPeersInRoom(roomId){
	const sockets = await io.in(roomId).fetchSockets();
	return sockets.map(socket => socket.data.user.jidUsername)
}

async function isRoomEmpty(roomId) {
	const sockets = await io.in(roomId).fetchSockets();
	return sockets.length === 0;
}

async function checkForTermination(roomId){
	try {
		if (await isRoomEmpty(roomId)) {
			await VMS.markCallEnded(roomId);
		}
	} catch (e) {
	}
}

async function fetchSocketsFromSameUser(socket, roomId) {
	const installationId = socket.data.user.installationId;
	const username = socket.data.user.username;
	const allSockets = await io.in(roomId).fetchSockets();
	const sockets = allSockets.filter(s => s.data.user.username === username && 
		s.data.user.installationId !== installationId
	);
	return sockets;
}

async function fetchUsersInCall(roomId) {
	const allSockets = await io.in(roomId).fetchSockets();
	const usersInCall = allSockets
		.filter(socket => {
			return socket.rooms.has(socket.data.user.jidUsername);
		})
		.map(socket => socket.data.user.jidUsername);
	return usersInCall;
}

async function isUserInCall(user, roomId) {
	const allSockets = await io.in(roomId).fetchSockets();
	const userSocket = allSockets.find(socket => {
		return socket.rooms.has(user.jidUsername);
	});
	return userSocket != null;
}

async function disconnectSocketWithSameInstallationIdForUser(user, roomId) {
	const allSockets = await io.in(roomId).fetchSockets();
	const userSocket = allSockets.find(socket => {
		return socket.data.user.jidUsername === user.jidUsername && socket.data.user.installationId === user.installationId;
	});
	if (userSocket) {
		//console.log(`Disconnecting... | installationId: ${user.installationId}, socketId: ${userSocket.id}`);
		userSocket.disconnect();
	}
	return userSocket != null;
}

// Query

async function fetchUserForSession(sessionToken, installationId){
	const q = new Parse.Query(Parse.Session);
	q.equalTo('sessionToken', sessionToken);
	q.equalTo('installationId', installationId);
	q.include('user');
	const session = await q.first({sessionToken: sessionToken});
	const user = session.get('user');
	const jidUsername = user.get('jidUsername');
	return {
		'installationId': installationId,
		'username': user.get('username'),
		'jidUsername': jidUsername,
		'peerId': `${jidUsername}#${installationId.slice(0, 6)}`,
		'info': VMS.getInfoFromUsers([user])?.[0]
	};
}

async function fetchCall(sessionToken, roomId){
	const q = new Parse.Query(VMS.CALL_TABLE);
	q.equalTo('roomId', roomId);
	return await q.first({sessionToken: sessionToken});
}

// Returns true if the call is new
async function checkAuthorization(userId, roomId) {
	const q = new Parse.Query(VMS.CALL_TABLE);
	q.select('participantsJids');
	q.equalTo('roomId', roomId);
	const calls = await q.find({useMasterKey: true});
	const count = calls.length;
	if (count === 0) {
		return true;
	} else if (count === 1) {
		if (calls[0].get('participantsJids').includes(userId)) {
			return false;
		} else {
			console.log(`User ${userId} is not authorized for room ${roomId}`);
			throw new Parse.Error(err.UNAUTHORIZED, "Unauthorized");
		}
	} else {
		console.log(`2 - User ${userId} is not authorized for room ${roomId}`);
		throw new Parse.Error(err.UNAUTHORIZED, "Unauthorized");
	}
}

function getStartParams(socket) {
	const auth = socket.handshake.auth;
	const params = {
		'participants': auth.participants,
		'audioOnly': auth.audioOnly.toLowerCase() === 'true',
		'name': auth.name
	}
	if (auth.avatar) {
		params.avatar = auth.avatar
	}
	if (auth.conversationType) {
		params.conversationType = +auth.conversationType
	}
	if (auth.conversationId) {
		params.conversationId = auth.conversationId
	}
	return params;
}

async function addParticipants(participantIds, call) {
	const currentParticipantIds = call.get('participantsJids');

	participantIds.forEach(participant => {
		if (!currentParticipantIds.includes(participant)) {
			currentParticipantIds.push(participant);
		}
	});

	const allUsersInCallQuery = new Parse.Query(Parse.User);
	allUsersInCallQuery.containedIn('jidUsername', currentParticipantIds);
	const allUsersInCall = await allUsersInCallQuery.find({useMasterKey: true});

	const usersToAdd = allUsersInCall.filter(user => participantIds.includes(user.get('jidUsername')));

	const acl = call.getACL();
	for (const user of usersToAdd){
		acl.setReadAccess(user, true);
	}

	call.set('participantsJids', currentParticipantIds);
	await call.save(null, {useMasterKey: true})

	return {
		'allUsers': allUsersInCall,
		'usersToAdd': usersToAdd
	}
}

async function updateCurrentPeers(roomId, participantIds) {
	try {
		const q = new Parse.Query(VMS.CALL_TABLE);
		q.equalTo('roomId', roomId);
		const call = await q.first({useMasterKey: true});
		call.set('currentPeers', participantIds);
		await call.save(null, {useMasterKey: true});
	} catch (e) {
	}
}


// +++ Utils +++

const maxRetries = 5;
const delay = 500;

Socket.prototype.emitToRoomWithRetry = async function(roomId, io, event, ...args) {
	return await _emitToRoomWithRetry(io, this, roomId, event, ...args);
}

async function emitToPeerWithRetry(peerId, io, event, ...args) {
	for (let attempt = 1; attempt <= maxRetries; attempt++) {
		const socket = await io.in(peerId).fetchSockets().then(sockets => sockets[0]);
		if (!socket) {
			//console.warn(`No socket found for peer ${peerId} on attempt ${attempt}`);
			if (attempt < maxRetries) {
				await new Promise((res) => setTimeout(res, delay)); // Wait before retrying
				continue;
			} else {
				//console.error(`Failed to find socket for peer ${peerId} after ${maxRetries} attempts`);
				return;
			}
		}
		try {
			//console.log(`Emitting ${event} to ${peerId} with args:`, args);
			const response = await socket.timeout(5000).emitWithAck(event, ...args);
			//console.log(`Successfully emitted ${event} to ${peerId} with response:`, response);
			return response; // Exit loop on success
		} catch (error) {
			//console.warn(`Attempt ${attempt}/${maxRetries} failed for ${event} to ${peerId}: ${error.message}`);
			if (attempt < maxRetries) {
				await new Promise((res) => setTimeout(res, delay)); // Wait before retrying
			}
		}
	}
}

// This function is the same as the one above, but it uses the RemoteSocket instance
async function emitToPeerWithRetryOnRemoteSocket(socket, event, ...args) {
	//console.log(`Emitting ${event} to ${socket.data.user.jidUsername} with args:`, args);
	for (let attempt = 1; attempt <= maxRetries; attempt++) {
        try {
            const response = await socket.timeout(5000).emitWithAck(event, ...args);
            //console.log(`Successfully emitted ${event} with response:`, response);
            return response; // Exit loop on success
        } catch (error) {
            //console.warn(`Attempt ${attempt}/${maxRetries} failed for ${event}: ${error.message}`);
            if (attempt < maxRetries) {
                await new Promise((res) => setTimeout(res, delay)); // Wait before retrying
            }
        }
    }
    //console.error(`Failed to emit ${event} after ${maxRetries} attempts`);
	//this.disconnect();
    //throw new Error(`emitWithRetry failed after ${maxRetries} attempts`);
}

async function _emitToRoomWithRetry(io, socket, roomId, event, ...args) {
	// Get the userId linked to sockets based on the roomId, excluding the socket that sent the message (if provided)
	const sockets = socket ?
		await io.in(roomId).except(socket.id).fetchSockets() :
		await io.in(roomId).fetchSockets();
	const userIds = sockets.map(s => s.data.user.jidUsername);

	await Promise.all(
		userIds.map(async (userId) => {
			for (let attempt = 1; attempt <= maxRetries; attempt++) {
				try {
					const sockets = await io.in(roomId).fetchSockets();
					const socket = sockets.find(s => s.data.user.jidUsername === userId);
					if (!socket) {
						if (attempt < maxRetries) {
							await new Promise((res) => setTimeout(res, delay)); // Wait before retrying
							continue;
						} else {
							return;
						}
					}
					const response = await socket.timeout(5000).emitWithAck(event, ...args);
					return response; // Exit loop on success
				} catch (error) {
					if (attempt < maxRetries) {
						await new Promise((res) => setTimeout(res, delay)); // Wait before retrying
					}
				}
			}
		})
	);
}