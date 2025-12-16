//
//  Signaler.swift
//  MessageniusCalls
//
//  Created by Francesco Cosentino on 27/04/24.
//

import Foundation
import OSLog
import MessageniusCore
import SocketIO
import RxSwift
import RxRelay
import WebRTC

@globalActor
private actor PeersActor {
    static let shared = PeersActor()
}

@globalActor
private actor IceActor {
    static let shared = IceActor()
}

final class Signaler {
    
    private let queue = DispatchQueue(label: "signaler-queue")
    
    static private let OK = "ok"
    
    weak var client: Client?
    weak var call: Call?
    
    private let socketManager: SocketManager
    private let socket: SocketIOClient
    
    let socketClientObservable = PublishSubject<SocketIOStatus>()
    
    let participantsObservable = PublishSubject<[Dictionary<String, String>]>()
    
    let reconnectingParticipantObservable = PublishSubject<String>()
    
    let remoteJoinObservable = PublishSubject<Void>()
    let remoteDeclineObservable = PublishSubject<Void>()
    
    let remoteOfferObservable = PublishSubject<(fromPeer: String, sdp: SessionDescription)>()
    let remoteAnswerObservable = PublishSubject<(fromPeer: String, sdp: SessionDescription)>()
    
    @PeersActor
    private let connectedPeers = BehaviorRelay(value: Set<String>())
    
    var connectedPeersObservable: Observable<Set<String>> {
        Observable.create { [weak self] observer in
            var observable: Disposable?
            Task { [weak self] in
                guard let self else { return }
                observable = await connectedPeers
                    .subscribe { elements in
                        observer.onNext(elements)
                    }
            }
            return Disposables.create {
                observable?.dispose()
            }
        }
    }
    
    func getConnectedPeers() async -> Set<String> {
        await connectedPeers.value
    }
    
    @PeersActor
    private let joinedPeers = BehaviorRelay(value: Set<String>())
    
    func getJoinedPeersWithoutMe(peers: Set<String>) -> Set<String> {
        guard let me = call?.me else { return Set<String>() }
        return peers.filter({ $0 != me.id })
    }
    
    var joinedPeersObservable: Observable<[String]> {
        Observable.create { [weak self] observer in
            var observable: Disposable?
            Task { [weak self] in
                guard let self else { return }
                observable = await joinedPeers
                    .subscribe { [weak self] elements in
                        guard let self else { return }
                        observer.onNext(Array(getJoinedPeersWithoutMe(peers: elements)))
                    }
            }
            return Disposables.create {
                observable?.dispose()
            }
        }
    }
    
    func getJoinedPeers() async -> [String] {
        await Array(getJoinedPeersWithoutMe(peers: joinedPeers.value))
    }
    
    private let bag = DisposeBag()
    
    let decoder = JSONDecoder()
    let encoder = JSONEncoder()

    private struct RetryPolicy {
        let timeout: TimeInterval
        let maxRetries: Int
        let delay: TimeInterval
        
        static let `default` = RetryPolicy(timeout: 5, maxRetries: 3, delay: 1)
    }
    
    private let negotiationEvents: Set<String> = ["offer", "answer"]
    private let reconnectEvent = "peer reconnect"
    private let iceEvent = "ice"
    private let acceptEvent = "accept"
    private let ringingEvent = "ringing"

    private let signalEventUpdatesSubject = PublishSubject<SignalEvent>()

    var signalEventUpdates: Observable<SignalEvent> {
        signalEventUpdatesSubject.asObservable()
    }

    var isSocketConnected: Bool {
        socket.status == .connected
    }
    
    init(client: Client, call: Call) {
        self.client = client
        self.call = call
        
        let logEnabled: Bool
        #if DEBUG
        logEnabled = true
        #else
        logEnabled = false
        #endif
        
        socketManager = SocketManager(socketURL: client.configuration.callSignalingURL!, config: [
            .log(logEnabled), .compress, .forceWebsockets(true), .reconnects(false)
        ])
        socketManager.handleQueue = queue
        socket = socketManager.defaultSocket
        socketManager.reconnect()
        
        handleReconnect()
        
        socket.on(clientEvent: .statusChange) { [weak self] _, _ in
            guard let self else { return }
            socketClientObservable.onNext(socket.status)
        }
        
        if call.connectionMap != nil {
            socket.onAny { [weak self] event in
                Task { @PeersActor [weak self] in
                    self?.call?.connectionMap?.update(serverSignal: event.event)
                }
                
                // Record incoming event
                let socketEvent = SignalEvent(
                    event: event.event,
                    direction: .incoming,
                    status: .acknowledged,
                    data: event.items ?? [],
                    timestamp: Date()
                )
                self?.addSocketEvent(socketEvent)
            }
        }
        
        socket.on("participants updated") { [weak self] data, ack in
            guard let self, let infoArray = data[safe: 0] as? Array<Dictionary<String, String>> else { return }
            ack.with(Self.OK)
            participantsObservable.onNext(infoArray)
        }
        
        socket.on("peers") { data, ack in
            guard let peers = data.first as? [String] else { return }
            ack.with(Self.OK)
            Task { @PeersActor [weak self] in
                guard let self else { return }
                connectedPeers.accept(Set(peers))
                
                // Exclude from joined peers those not connected
                var joinedPeers = await getJoinedPeers()
                joinedPeers.removeAll(where: { !peers.contains($0) })
                self.joinedPeers.accept(Set(joinedPeers))
            }
        }
        
        socket.on("peer connected") { data, ack in
            guard let peer = data.first as? String else { return }
            ack.with(Self.OK)
            Task { @PeersActor [weak self] in
                guard let self else { return }
                
                // Update connected peers
                var val = connectedPeers.value
                val.insert(peer)
                connectedPeers.accept(val)
                
                // Fire candidates to newly connected peer
                sendCandidates(toPeer: peer)
            }
        }
        
        socket.on("peers joined") { data, ack in
            guard let peers = data.first as? [String] else { return }
            ack.with(Self.OK)
            Task { @PeersActor [weak self] in
                guard let self else { return }
                joinedPeers.accept(Set(peers))
            }
        }
        
        socket.on("peer joined") { data, ack in
            guard let peer = data.first as? String else { return }
            ack.with(Self.OK)
            Task { @PeersActor [weak self] in
                guard let self else { return }
                
                // Update connected peers
                var val = joinedPeers.value
                val.insert(peer)
                joinedPeers.accept(val)
                
                // Fire candidates to newly connected peer
                sendCandidates(toPeer: peer)
            }
        }
        
        socket.on("remote join") { [weak self] _, ack in
            guard let self else { return }
            ack.with(Self.OK)
            remoteJoinObservable.onNext(())
        }
        
        socket.on("remote decline") { [weak self] _, ack in
            guard let self else { return }
            //ack.with(Self.OK)
            remoteDeclineObservable.onNext(())
        }
        
        socket.on("peer reconnect") { [weak self] data, ack in
            guard let self, let fromPeer = data.first as? String else { return }
            ack.with(Self.OK)
            Task { [weak self] in
                guard let self, let call = self.call else { return }
                _ = await call.shouldHandleIncomingSignal(event: reconnectEvent, fromPeer: fromPeer)
                reconnectingParticipantObservable.onNext(fromPeer)
            }
        }
        
        socket.on("ice") { data, ack in
            guard let fromPeer = data[safe: 0] as? String, let cArray = data[safe: 1] as? Array<Dictionary<String, Any>> else { return }
            ack.with(Self.OK)
            let candidates = cArray.compactMap({ IceCandidate(dict: $0) })
            Task { [weak self] in
                await self?.didReceiveRemoteCandidates(candidates, fromPeer: fromPeer)
            }
        }
        
        socket.on("offer") { data, ack in
            guard let fromPeer = data[safe: 0] as? String, let _sdp = data[safe: 1] as? Dictionary<String, Any>, let sdp = SessionDescription(dictionary: _sdp) else { return }
            ack.with(Self.OK)
            Task { [weak self] in
                guard let self, let call = self.call else { return }
                guard await call.shouldHandleIncomingSignal(event: "offer", fromPeer: fromPeer) else { return }
                remoteOfferObservable.onNext((fromPeer, sdp))
            }
        }

        socket.on("answer") { data, ack in
            guard let fromPeer = data[safe: 0] as? String, let _sdp = data[safe: 1] as? Dictionary<String, Any>, let sdp = SessionDescription(dictionary: _sdp) else { return }
            ack.with(Self.OK)
            Task { [weak self] in
                guard let self, let call = self.call else { return }
                guard await call.shouldHandleIncomingSignal(event: "answer", fromPeer: fromPeer) else { return }
                remoteAnswerObservable.onNext((fromPeer, sdp))
            }
        }

        socket.on("ringing") { data, ack in
            guard let fromPeer = data.first as? String else { return }
            ack.with(Self.OK)
            Task { [weak self] in
                guard let self, let call = self.call else { return }
                guard await call.shouldHandleIncomingSignal(event: "ringing", fromPeer: fromPeer) else { return }
                await call.setParticipantRinging(fromPeer)
            }
        }
        
        socket.on("end") { data, ack in
            guard let fromPeer = data[safe: 0] as? String, let reason = data[safe: 1] as? String else { return }
            //ack.with(Self.OK)
            Task { [weak self] in
                await self?.call?.setParticipantEnded(fromPeer, reason: EndReason(rawValue: reason) ?? .terminated)
            }
        }
        
        socket.on("audio on") { [weak self] data, ack in
            guard let fromPeer = data[safe: 0] as? String, let enabled = data[safe: 1] as? Bool else { return }
            ack.with(Self.OK)
            self?.call?.rtcClient.setAudio(enabled: enabled, forPeer: fromPeer)
        }
        
        socket.on("video on") { [weak self] data, ack in
            guard let fromPeer = data[safe: 0] as? String, let enabled = data[safe: 1] as? Bool else { return }
            ack.with(Self.OK)
            self?.call?.rtcClient.setVideo(enabled: enabled, forPeer: fromPeer)
        }
        
        socket.on("request video") { [weak self] data, ack in
            guard let call = self?.call, let fromPeer = data[safe: 0] as? String else { return }
            ack.with(Self.OK)
            call.setVideoPermission(.receivedRequest)
            call.rtcClient.setVideo(enabled: true, forPeer: fromPeer)
        }
        
        socket.on("accept video") { [weak self] data, ack in
            guard let call = self?.call, let fromPeer = data[safe: 0] as? String else { return }
            ack.with(Self.OK)
            call.setVideoPermission(.enabled)
            call.rtcClient.setVideo(enabled: true, forPeer: fromPeer)
        }
        
        socket.on("decline video") { [weak self] data, ack in
            guard let call = self?.call, let fromPeer = data[safe: 0] as? String else { return }
            ack.with(Self.OK)
            call.setVideoPermission(.declined)
            call.rtcClient.setVideo(enabled: false, forPeer: fromPeer)
        }
        
        call.rtcClient.onLocalCandidateGenerated
            .subscribe(onNext: { [weak self] (peer, candidate) in
                self?.didGenerateIceCandidate(IceCandidate(from: candidate), forPeer: peer)
            })
            .disposed(by: bag)
        
        call.rtcClient.onConnectionStateChanged
            .subscribe(onNext: { [weak self] (peer, state) in
                Task { [weak self] in
                    await self?.call?.updateParticipant(peer, state: state)
                }
            })
            .disposed(by: bag)
    }
    
    func connect(startParams: [String: Any]? = nil, reconnecting: Bool = false) {
        Task {
            guard let sessionToken = await client?.getSessionToken(),
                  let installationId = await client?.getInstallationId(),
                  let roomId = call?.sessionId
            else {
                return
            }
            
            var payload: [String: Any] = [
                "token": sessionToken,
                "installationId": installationId,
                "roomId": roomId
            ]
            
            if let startParams {
                payload["start"] = "true"
                startParams.forEach { k, v in
                    payload[k] = "\(v)"
                }
            } else if reconnecting {
                payload["reconnect"] = "true"
            }
            
            socket.connect(withPayload: payload, timeoutAfter: 30) { [weak self] in
                self?.connect(startParams: startParams, reconnecting: reconnecting)
            }
        }
    }
    
    private func handleReconnect() {
        socketClientObservable
            .distinctUntilChanged()
            .filter({ $0 == .disconnected })
            .delay(.seconds(1), scheduler: SerialDispatchQueueScheduler(qos: .default))
            .subscribe(onNext: { [weak self] _ in
                self?.connect(reconnecting: true)
            })
            .disposed(by: bag)
    }
    
    func disconnect() {
        socket.removeAllHandlers()
        socket.disconnect()
    }
    
    // MARK: - Send events
    
    private func executeWhenPeerConnected(peer: String, action: @escaping () -> Void) {
        Task { @PeersActor [weak self] in
            guard let self else { return }
            connectedPeers
                .distinctUntilChanged()
                .take(until: { $0.contains(peer) })
                .subscribe(onCompleted: {
                    action()
                })
                .disposed(by: bag)
        }
    }

    func sendOffer(_ sdp: SessionDescription, toPeer peer: String) {
        executeWhenPeerConnected(peer: peer) { [weak self] in
            if let sdp = try? sdp.socketRepresentation() {
                self?.emitWithRetry("offer", peer, sdp)
            }
        }
    }
    
    func sendAnswer(_ sdp: SessionDescription, toPeer peer: String) {
        executeWhenPeerConnected(peer: peer) { [weak self] in
            if let sdp = try? sdp.socketRepresentation() {
                self?.emitWithRetry("answer", peer, sdp)
            }
        }
    }
    
    func sendAccept() {
        emitWithRetry("accept")
    }
    
    /// Signal that I'm joining the call
    func sendJoin() async {
        await withCheckedContinuation { continuation in
            emitWithRetry("join")
            continuation.resume()
        }
    }
    
    /// Request a participant to join the call by ringing the device
    func sendJoinRequest(toPeer peer: String) {
        emitWithRetry("join request", peer)
    }
    
    func sendReconnect(toPeer peer: String) {
        executeWhenPeerConnected(peer: peer) { [weak self] in
            self?.emitWithRetry("peer reconnect", peer)
        }
    }
    
    func sendRinging(toPeer peer: String) {
        emitWithRetry("ringing", peer)
    }
    
    func sendEnd(endReason: EndReason = .terminated) {
        let event = SignalEvent(
            event: "end",
            direction: .outgoing,
            status: .sent,
            data: [endReason.rawValue]
        )
        addSocketEvent(event)
        socket.emit("end", endReason.rawValue)
    }
    
    func sendAudioEnabled(_ enabled: Bool, toPeers peers: [String]? = nil) {
        let event = "audio on"
        if let peers {
            emitWithRetry(event, enabled, peers)
        } else {
            emitWithRetry(event, enabled)
        }
    }
    
    func sendCameraEnabled(_ enabled: Bool, toPeers peers: [String]? = nil) {
        let event = "video on"
        if let peers {
            emitWithRetry(event, enabled, peers)
        } else {
            emitWithRetry(event, enabled)
        }
    }
    
    func requestVideoPermission() {
        emitWithRetry("request video")
    }
    
    func acceptVideo() {
        emitWithRetry("accept video")
    }
    
    func declineVideo() {
        emitWithRetry("decline video")
    }
    
    func addParticipants(_ ids: [String]) {
        emitWithRetry("add participants", ids)
    }
    
    // MARK: - Handle ICE candidates
    
    private var localIceCandidates = IceCandidateList()
    
    @IceActor
    private var remoteIceCandidates = IceCandidateList()
    
    private func didGenerateIceCandidate(_ candidate: IceCandidate, forPeer peer: String) {
        localIceCandidates.add(candidate, forPeer: peer)
        sendCandidates(toPeer: peer)
    }
    
    private func sendCandidates(toPeer peer: String) {
        emitWithRetry("ice", peer, localIceCandidates.socketValue(forPeer: peer))
    }
    
    @IceActor
    private func didReceiveRemoteCandidates(_ candidates: [IceCandidate], fromPeer peer: String) async {
        let current = remoteIceCandidates[peer]
        let diff = diffIterative(current, candidates, with: ==)
        
        diff.inserted.forEach { candidate in
            remoteIceCandidates.add(candidate, forPeer: peer)
        }
        
        await diff.inserted.asyncForEach { [weak self] candidate in
            try? await self?.call?.rtcClient.set(remoteCandidate: candidate.rtcIceCandidate, peer: peer)
        }
    }
    
    // MARK: - Socket Emit With Retry
    
    private func retryPolicy(for event: String) -> RetryPolicy {
        if negotiationEvents.contains(event) {
            return RetryPolicy(timeout: 12, maxRetries: 0, delay: 0)
        }
        if event == reconnectEvent {
            return RetryPolicy(timeout: 8, maxRetries: 2, delay: 2)
        }
        if event == iceEvent {
            return RetryPolicy(timeout: 6, maxRetries: 2, delay: 1.5)
        }
        if event == acceptEvent || event == ringingEvent {
            return RetryPolicy(timeout: 10, maxRetries: 0, delay: 0)
        }
        return .default
    }
    
    private func emitWithRetry(_ event: String, _ items: SocketData...) {
        // Check if socket is connected
        if socket.status != .connected {
            // If not connected, wait for connection with a 30 second timeout
            let connectionTimeout: Int = 30
            let policy = retryPolicy(for: event)
            
            // Temporary subscription to monitor connection status
            let disposable = socketClientObservable
                .take(until: { $0 == .connected })
                .timeout(.seconds(connectionTimeout), scheduler: SerialDispatchQueueScheduler(qos: .background))
                .subscribe(
                    onNext: { [weak self] _ in
                        guard let self = self else { return }
                        // Socket connected, proceed with emission
                        self._emitWithRetry(event: event,
                                             attempt: 1,
                                             policy: policy,
                                             completion: { _ in },
                                             items)
                    },
                    onError: { error in
                        // Timeout reached, cannot proceed with emission
                        print("Timeout reached waiting for socket connection: \(event)")
                    }
                )
            
            // Add subscription to bag for memory management
            bag.insert(disposable)
        } else {
            // Socket already connected, proceed directly with emission
            let policy = retryPolicy(for: event)
            _emitWithRetry(event: event,
                           attempt: 1,
                           policy: policy,
                           completion: { _ in },
                           items)
        }
    }

    private func _emitWithRetry(event: String,
                                attempt: Int = 1,
                                policy: RetryPolicy,
                                completion: @escaping (Bool) -> Void,
                                _ items: SocketData...,
                                eventId: UUID? = nil) {
        
        socketManager.handleQueue.async { [weak self] in
            guard let self = self else { return }
            
            let currentEventId: UUID
            if let eventId = eventId {
                // Update the status of the existing event for retry
                self.updateSocketEventStatus(id: eventId, newStatus: .retry(attempt: attempt))
                currentEventId = eventId
            } else {
                // Create a new event only on first attempt
                let socketEvent = SignalEvent(
                    event: event,
                    direction: .outgoing,
                    status: .sent,
                    data: items
                )
                self.addSocketEvent(socketEvent)
                currentEventId = socketEvent.id
            }
            
            self.socket.emitWithAck(event, items).timingOut(after: policy.timeout) { [weak self] data in
                guard let self = self else { return }

                if let status = data.first as? String, status == SocketAckStatus.noAck.rawValue {
                    if attempt < policy.maxRetries {
                        self.socketManager.handleQueue.asyncAfter(deadline: .now() + policy.delay) { [weak self] in
                            guard let self = self else { return }
                            self._emitWithRetry(event: event,
                                                attempt: attempt + 1,
                                                policy: policy,
                                                completion: completion,
                                                items,
                                                eventId: currentEventId)
                        }
                    } else {
                        // Update event status to failed
                        self.updateSocketEventStatus(id: currentEventId, newStatus: .failed(attempts: attempt))
                        completion(false)
                    }
                } else {
                    // Update event status to acknowledged
                    self.updateSocketEventStatus(id: currentEventId, newStatus: .acknowledged)
                    completion(true)
                }
            }
        }
    }
    
    // MARK: - Signal events
    
    let signalEventsRelay = BehaviorRelay<[SignalEvent]>(value: [])
    
    public var signalEvents: Observable<[SignalEvent]> {
        signalEventsRelay.asObservable()
    }
    
    private func addSocketEvent(_ event: SignalEvent) {
        var currentEvents = signalEventsRelay.value
        currentEvents.append(event)
        signalEventsRelay.accept(currentEvents)
        signalEventUpdatesSubject.onNext(event)
    }

    private func updateSocketEventStatus(id: UUID, newStatus: SignalEvent.Status) {
        var currentEvents = signalEventsRelay.value
        if let index = currentEvents.firstIndex(where: { $0.id == id }) {
            currentEvents[index].status = newStatus
            signalEventsRelay.accept(currentEvents)
            signalEventUpdatesSubject.onNext(currentEvents[index])
        }
    }
    
    // MARK: - Debug
    
    func debugDisconnect() {
        socket.disconnect()
    }
    
    func debugReconnect() {
        connect(reconnecting: true)
    }
}
