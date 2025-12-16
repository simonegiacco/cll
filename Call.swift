//
//  Call.swift
//  MessageniusCore
//
//  Created by Francesco Cosentino on 04/10/23.
//

import Foundation
import WebRTC
import RxSwift
import RxRelay
import RxSwiftExt
import OSLog
import MessageniusCore

@globalActor
public actor CallActor {
    public static let shared = CallActor()
}

@globalActor
actor ConnectionActor {
    static let shared = ConnectionActor()
}

public class Call {
    
    public enum State: Equatable {
        case created
        case ringing    // as a receiver, when the call can be accepted or declined; as a caller, when at least one of the participants is ringing
        case answered   // as a receiver, when the user has just accepted the call
        case connecting
        case connected
        case ended(reason: EndReason)
        case closed
    }
    
    public enum Kind: Int {
        case oneToOne = 0
        case group
    }
    
    public enum VideoPermission: Equatable {
        case disabled
        case sentRequest
        case receivedRequest
        case declined
        case enabled
    }
    
    public enum StartMode {
        case start
        case answer
        case join
        case requested
    }
    
    static let queue = DispatchQueue(label: "call")
    static let scheduler = SerialDispatchQueueScheduler(queue: queue,
                                                          internalSerialQueueName: "call-scheduler")
    
    static var trackConnections = false
    static var mustRequestVideo = false
    
    @ReadWrite
    public private(set) var state = RxProperty(State.created)
    
    @ReadWrite
    public private(set) var participants = RxProperty<[CallParticipant]>([])
    
    @ReadWrite
    public private(set) var connectedAt = RxProperty<Date?>(nil)
    
    @ReadWrite
    public private(set) var isAudioMuted = RxProperty(false)
    
    @ReadWrite
    public private(set) var isVideoEnabled = RxProperty(false)
    
    @ReadWrite
    public private(set) var videoPermission = RxProperty(VideoPermission.disabled)
    
    @ReadWrite
    public private(set) var kind = RxProperty(Kind.oneToOne)
    
    @ReadWrite
    public private(set) var displayName = RxProperty("")
    
    @ReadWrite
    public private(set) var displayAvatar = RxProperty<URL?>(nil)
    
    public var localVideoView: RxProperty<CallVideoView?> {
        rtcClient.localVideoView
    }
    
    public var remoteVideoViews: RxProperty<[String: CallVideoView]> {
        rtcClient.remoteVideoViews
    }
    
    public var mutedParticipants: RxProperty<Set<String>> {
        rtcClient.mutedAudioTracks
    }
    
    public var useBackCamera: RxProperty<Bool> {
        rtcClient.useBackCamera
    }
    
    public var peerStatistics: Observable<PeerStatistics> {
        rtcClient.peerStatistics
    }
    
    public var signalEvents: Observable<[SignalEvent]> {
        signaler.signalEventsRelay.asObservable()
    }
    
    public let connectionMap = trackConnections ? ConnectionMap() : nil

    @ConnectionActor
    private let havingRemoteOffer = BehaviorRelay(value: Set<String>())

    private static let negotiationRetryLimit = 3
    private static let negotiationRetryDelay: UInt64 = 1_000_000_000

    @ConnectionActor
    private var reconnectionInFlight = Set<String>()

    @ConnectionActor
    private var negotiatingPeers = Set<String>()

    @ConnectionActor
    private var negotiationFailureCounters = [String: Int]()

    private enum PeerSignalStage {
        case idle
        case ringing
        case accepted
        case answered
    }

    @ConnectionActor
    private var peerSignalStages = [String: PeerSignalStage]()
    
    public let me: CallParticipant
    
    let senderId: String
    
    public let startMode: StartMode
    
    let type: CallType
    
    public let chatId: String?
    
    public let createdAt = Date()
    
    /// Local id, used to track the call with CallKit
    let uuid: UUID
    
    /// Session id used between remote peers
    public let sessionId: String
    
    private var isCallConnected = false
    private var isCallEndProcessed = false
    private var status = CallStatusValues.kCallStatusCreated
    
    /// It's the objectId of the Parse object.
    /// It's nil for a just created call; in this case it's updated after startCall
    var remoteObjectId: String?
    
    var isCallKitClosed = false
    let isAudioSessionEnabled = BehaviorRelay(value: false)
    
    // Rx
    private let bag = DisposeBag()
    
    // Handlers
    weak var callManager: CallManager?
    let rtcClient: RTCClient
    private(set) var signaler: Signaler!
    
    static let timeout = 60
    
    init?(callManager: CallManager,
          startMode: StartMode,
          uuid: UUID = UUID(),
          sessionId: String = UUID().uuidString,
          participants: [CallParticipant],
          currentPeers: [String]?,
          me: CallParticipant,
          senderId: String,
          isVideo: Bool,
          displayName: String,
          displayAvatar: URL?,
          chatId: String?,
          initialAudioMuted: Bool = false) {
        
        guard let client = callManager.client else {
            return nil
        }
        
        Logger.calls.debug("Created call | sessionId: \(sessionId)")
        
        let getKind = {
            participants.count == 1 ? Kind.oneToOne : .group
        }
        
        self.callManager = callManager
        self.startMode = startMode
        self.uuid = uuid
        self.sessionId = sessionId
        self.me = me
        self.senderId = senderId
        self.type = isVideo ? .video : .audio
        self.chatId = callManager.getCallConversationId(chatId: chatId, chatType: getKind().rawValue,
                                                        participantIds: participants.map(\.id).joined(separator: ","))
        
        let participantIds = participants.map(\.id)
        
        rtcClient = RTCClient(peers: [], connectionConfiguration: client.configuration)
        signaler = Signaler(client: client, call: self)
        
        _participants.accept(participants)
        _isVideoEnabled.accept(isVideo)
        _videoPermission.accept(isVideo ? .enabled : .disabled)
        _kind.accept(chatId == nil ? .oneToOne : .group)
        _displayName.accept(displayName.components(separatedBy: " @ ")[safe: 1] ?? displayName)
        _displayAvatar.accept(displayAvatar)
        _isAudioMuted.accept(initialAudioMuted)
        
        // Set disconnected those participants who we know are not currently in the call
        Task {
            if let currentPeers {
                await participants.asyncForEach { p in
                    if !currentPeers.contains(p.id) {
                        await p.setPeerState(.disconnected)
                    }
                }
            }
        }
        
        let startParams: [String: Any]? = if startMode == .start {
            CallAPI.startParameters(participants: participantIds,
                                    audioOnly: type == .audio,
                                    name: kind.value == .group ? displayName : nil,
                                    avatar: kind.value == .group ? displayAvatar?.absoluteString : nil,
                                    conversationType: chatId == nil ? 0 : 1,
                                    conversationId: chatId)
        } else {
            nil
        }
        signaler.connect(startParams: startParams)
        
        setup()
        
        Observable.concat(
            signaler.socketClientObservable
                .filter({ $0 == .connected })
                .take(1).mapTo(Void()),
            rtcClient.isClientReady.asObservable()
                .take(while: { $0 == false }).mapTo(Void())
        )
            .subscribe(onCompleted: { [weak self] in
                self?.onReady()
            })
            .disposed(by: bag)
        
        // Log
        state.asObservable()
            .subscribe(onNext: { s in
                Logger.calls.debug("Call state: \(s)")
            })
            .disposed(by: bag)
    }
    
    deinit {
        signaler.disconnect()
    }
    
    private func setup() {
        // FIXME: improve
        prepareAudio()
        
        if connectionMap != nil {
            trackConnectionStates()
        }
        driveDisplayName()
        driveReadyToConnect()
        trackPeersHavingRemoteOffer()
        synthesizeParticipantsState()
        monitorConnectionTime()
        checkForNoAnswer()
        shutdownVideoOnCallEnd()
        driveAudioMuted()
        driveLocalVideo()
        driveSignalingToConnectedPeers()
        driveSpeakerOnVideocall()
        driveVideoPermissionRequest()
        driveAcceptedVideoPermission()
        driveDeclinedVideoPermission()
        driveKindUpdate()
        driveParticipantsUpdate()
        driveSocketDisconnection()
        driveDisableCameraOnBackground()
        detectPeerReconnection()
        drivePeerReconnection()
        observeNegotiationSignalEvents()
        driveSendAccept()
        driveRemoteJoinAction()
        driveRemoteDeclineAction()
    }
    
    private func onReady() {
        let participantIds = participants.value.map(\.id)
        
        switch startMode {
        case .start:
            break
        case .answer:
            ring()
        case .join:
            join()
        case .requested:
            requested()
        }
        
        if type == .video {
            Task { @CallActor in
                participantIds.forEach { id in
                    rtcClient.setVideo(enabled: true, forPeer: id)
                }
            }
        }
    }
    
    private func driveDisplayName() {
        guard kind.value == .oneToOne else { return }
        participants.changed
            .subscribe(onNext: { [weak self] participants in
                guard let self, let callManager else { return }
                _displayName.accept(callManager.getCallDisplayName(fromParticipants: participants))
            })
            .disposed(by: bag)
    }
    
    private func driveReadyToConnect() {
        Observable.combineLatest(
            Observable.just(startMode),
            state.asObservable()
        )
        .take(until: { $0 == .start || $1 == .answered })
        .subscribe(onCompleted: { [weak self] in
            Task { [weak self] in
                await self?.driveOfferAnswer()
            }
        })
        .disposed(by: bag)
    }
    
    @ConnectionActor
    private func driveOfferAnswer() {
        signaler.remoteOfferObservable
            .subscribe(onNext: { [weak self] (fromPeer: String, sdp: SessionDescription) in
                guard let self else { return }
                Task { [weak self] in
                    guard let self else { return }
                    do {
                        try await rtcClient.set(remoteSdp: sdp.rtcSessionDescription, peer: fromPeer)
                        await processParticipantsForAnswer([fromPeer])
                    } catch {
                        Logger.calls.error("set remote offer ERROR | id: \(fromPeer) | error: \(error)")
                    }
                    await conveyOffersForParticipants([fromPeer])
                }
            })
            .disposed(by: bag)
        
        signaler.remoteAnswerObservable
            .subscribe(onNext: { [weak self] (fromPeer: String, sdp: SessionDescription) in
                guard let self else { return }
                Task { [weak self] in
                    guard let self else { return }
                    do {
                        try await rtcClient.set(remoteSdp: sdp.rtcSessionDescription, peer: fromPeer)
                    } catch {
                        Logger.calls.error("set remote answer ERROR | id: \(fromPeer) | error: \(error)")
                    }
                }
            })
            .disposed(by: bag)
        
        Observable.concat(.just([]), signaler.joinedPeersObservable)
            .pairwise()
            .map({ (prev, curr) in
                diffIterative(prev, curr, with: ==).inserted
            })
            .subscribe(onNext: { [weak self] participantIds in
                guard !participantIds.isEmpty else { return }
                Task { [weak self] in
                    // Process participants added
                    guard let self else { return }
                    
                    let ignoringStates: Set<RTCPeerConnectionState> = [.connecting, .connected]
                    
                    let joinedPeers = await signaler.getJoinedPeers()
                        .filter { id in
                            guard let p = self.participants.value.first(where: { $0.id == id }) else { return false }
                            return p.peerState == .new
                            //return ignoringStates.contains(p.peerState) == false
                        }
                    
                    guard !joinedPeers.isEmpty else { return }
                    
                    await conveyOffersForParticipants(participantIds)
                }
            })
            .disposed(by: bag)
    }

    private func conveyOffersForParticipants(_ participantIds: [String]) async {
        let toOffer = participantIds.reduce(into: [String]()) { result, id in
            if me.id < id {
                result.append(id)
            }
        }
        guard toOffer.isEmpty == false else { return }
        await processParticipantsForOffer(toOffer)
    }
    
    private func trackPeersHavingRemoteOffer() {
        rtcClient.onSignalingStateChanged
            .subscribe(onNext: { [weak self] (peer, state) in
                Task { @ConnectionActor [weak self] in
                    guard let self else { return }
                    var val = havingRemoteOffer.value
                    if val.contains(peer), state != .haveRemoteOffer {
                        val.remove(peer)
                    } else if !val.contains(peer), state == .haveRemoteOffer {
                        val.insert(peer)
                    }
                    havingRemoteOffer.accept(val)
                }
            })
            .disposed(by: bag)
    }

    @ConnectionActor
    private func beginReconnection(for peer: String) -> Bool {
        if reconnectionInFlight.contains(peer) {
            return false
        }
        reconnectionInFlight.insert(peer)
        return true
    }

    @ConnectionActor
    private func endReconnection(for peer: String) {
        reconnectionInFlight.remove(peer)
    }

    @ConnectionActor
    private func beginNegotiation(for peer: String) -> Bool {
        if negotiatingPeers.contains(peer) {
            return false
        }
        negotiatingPeers.insert(peer)
        return true
    }

    @ConnectionActor
    private func endNegotiation(for peer: String) {
        negotiatingPeers.remove(peer)
    }

    @ConnectionActor
    private func resetPeerSignalStage(for peer: String) {
        peerSignalStages[peer] = .idle
    }

    @ConnectionActor
    @discardableResult
    func shouldHandleIncomingSignal(event: String, fromPeer peer: String?) -> Bool {
        guard let peer else { return true }

        if event == "peer reconnect" {
            peerSignalStages[peer] = .idle
            return true
        }

        let currentStage = peerSignalStages[peer] ?? .idle
        let (allowed, nextStage) = transitionForPeerSignal(currentStage, event: event)

        if allowed {
            if let nextStage {
                peerSignalStages[peer] = nextStage
            } else if peerSignalStages[peer] == nil {
                peerSignalStages[peer] = currentStage
            }
        }

        return allowed
    }

    @ConnectionActor
    private func transitionForPeerSignal(_ stage: PeerSignalStage, event: String) -> (Bool, PeerSignalStage?) {
        switch event {
        case "ringing":
            switch stage {
            case .idle:
                return (true, .ringing)
            case .ringing, .accepted, .answered:
                return (false, nil)
            }
        case "accept":
            switch stage {
            case .idle, .ringing:
                return (true, .accepted)
            case .accepted, .answered:
                return (false, nil)
            }
        case "answer":
            switch stage {
            case .idle, .ringing, .accepted:
                return (true, .answered)
            case .answered:
                return (false, nil)
            }
        default:
            return (true, nil)
        }
    }

    @ConnectionActor
    private func registerNegotiationFailure(for peer: String) -> Bool {
        let next = (negotiationFailureCounters[peer] ?? 0) + 1
        negotiationFailureCounters[peer] = next
        return next <= Self.negotiationRetryLimit
    }

    @ConnectionActor
    private func resetNegotiationFailures(for peer: String) {
        negotiationFailureCounters.removeValue(forKey: peer)
    }

    private func scheduleNegotiationRecovery(for peer: String, event: String) async {
        guard await registerNegotiationFailure(for: peer) else {
            Logger.calls.error("Negotiation recovery skipped, retries exhausted | peer: \(peer) | event: \(event)")
            return
        }

        try? await Task.sleep(nanoseconds: Self.negotiationRetryDelay)

        guard await beginReconnection(for: peer) else {
            return
        }

        Logger.calls.debug("Retrying negotiation after signal failure | peer: \(peer) | event: \(event)")
        signaler.sendReconnect(toPeer: peer)
        await rtcClient.remakeConnection(forPeer: peer)
        await conveyOffersForParticipants([peer])
        await endReconnection(for: peer)
    }

    @ConnectionActor
    private func processParticipantsForOffer(_ ids: [String]) async {
        for id in ids {
            resetPeerSignalStage(for: id)
            guard beginNegotiation(for: id) else { continue }
            defer { endNegotiation(for: id) }
            do {
                let sdp = try await rtcClient.offer(peer: id)
                signaler.sendOffer(SessionDescription(from: sdp), toPeer: id)
            } catch {
                Logger.calls.error("offer ERROR | id: \(id) | error: \(error)")
            }
        }
    }

    @ConnectionActor
    private func processParticipantsForAnswer(_ ids: [String]) async {
        ids.forEach { id in
            havingRemoteOffer.asObservable()
                .filter { $0.contains(id) }
                .map { _ in id }
                .take(1)
                .subscribe(onNext: { [weak self] peer in
                    Task { [weak self] in
                        guard let self else { return }
                        guard await self.beginNegotiation(for: peer) else { return }
                        do {
                            let sdp = try await rtcClient.answer(peer: peer)
                            signaler.sendAnswer(SessionDescription(from: sdp), toPeer: peer)
                        } catch {
                            Logger.calls.error("answer ERROR | id: \(id) | error: \(error)")
                        }
                        await self.endNegotiation(for: peer)
                    }
                })
                .disposed(by: bag)
        }
    }
    
    private func monitorConnectionTime() {
        state.changed
            .take(while: { $0 != .connected })
            .subscribe(onCompleted: { [weak self] in
                self?._connectedAt.accept(Date())
            })
            .disposed(by: bag)
    }
    
    /// Until the first participant connects, if the call remains 'connecting' too long, terminate with no answer
    private func checkForNoAnswer() {
        let isWaiting: (State) -> Bool = { stateValue in
            stateValue == .created || stateValue == .connecting || stateValue == .ringing
        }
        
        let stateObservable = state.asObservable()
            .distinctUntilChanged()
            .take(while: { isWaiting($0) })
            .share()
        
        stateObservable
            .flatMapLatest({ [weak stateObservable, weak self] stateValue -> Observable<Bool> in
                guard let stateObservable, let self else { return .just(false) }

                if isWaiting(stateValue) {
                    return .just(true)
                        .delay(.seconds(Call.timeout), scheduler: Call.scheduler)
                        .take(until: stateObservable)
                        .ignoreWhen({ [weak self] _ in
                            !isWaiting(self?.state.value ?? .connected)
                        })
                } else {
                    return .just(false)
                }
            })
            .distinctUntilChanged()
            .subscribe(onNext: { [weak self] isWaitingTooLong in
                guard let self else { return }
                if isWaitingTooLong {
                    Task {
                        await self.end(reason: .noreply, publish: true)
                    }
                }
            })
            .disposed(by: bag)
    }
    
    private func shutdownVideoOnCallEnd() {
        state.asObservable()
            .filter({ $0.isEnded() != nil })
            .subscribe(onNext: { [weak self] _ in
                guard let self else { return }
                Task { @CallActor in
                    self.rtcClient.shutdownVideo()
                }
            })
            .disposed(by: bag)
    }
    
    private func driveKindUpdate() {
        participants.asObservable()
            .take(while: { [weak self] _ in
                self?.kind.value == .oneToOne
            })
            .subscribe(onNext: { [weak self] participants in
                self?._kind.accept(participants.count == 1 ? .oneToOne : .group)
            })
            .disposed(by: bag)
    }
    
    /// Disconnect signaler on call ended
    private func driveSocketDisconnection() {
        state.asObservable()
            .take(until: { $0.isEnded() != nil })
            .subscribe(onCompleted: { [weak self] in
                self?.signaler.disconnect()
            })
            .disposed(by: bag)
    }
    
    private func driveDisableCameraOnBackground() {
        callManager?.client?.application?.rx.appState
            .distinctUntilChanged()
            .subscribe(onNext: { [weak self] appState in
                guard let self else { return }
                guard isVideoEnabled.value else { return }
                if appState != .active {
                    signaler.sendCameraEnabled(false)
                } else {
                    signaler.sendCameraEnabled(true)
                }
            })
            .disposed(by: bag)
    }
    
    private func driveSendAccept() {
        state.asObservable()
            .distinctUntilChanged()
            .filter({ $0 == .answered })
            .flatMapLatest({ [weak self] _ -> Observable<Void> in
                guard let self else { return .empty() }
                if signaler.isSocketConnected {
                    return .just(())
                }
                return signaler.socketClientObservable
                    .filter({ $0 == .connected })
                    .take(1)
                    .mapTo(Void())
            })
            .subscribe(onNext: { [weak self] in
                self?.signaler.sendAccept()
            })
            .disposed(by: bag)
    }
    
    private func driveRemoteJoinAction() {
        signaler.remoteJoinObservable
            .subscribe(onNext: { [weak self] in
                guard let self else { return }
                Task {
                    await self.updateState(.ended(reason: .taken))
                }
            })
            .disposed(by: bag)
    }
    
    private func driveRemoteDeclineAction() {
        signaler.remoteDeclineObservable
            .subscribe(onNext: { [weak self] in
                guard let self else { return }
                Task {
                    await self.end(reason: .terminated, publish: false)
                }
            })
            .disposed(by: bag)
    }
    
    // MARK: - Actions
    
    private func ring() {
        signaler.sendRinging(toPeer: senderId)
        Task {
            await updateState(.ringing)
        }
    }
    
    private func join() {
        Task {
            await signaler.sendJoin()
            await answer()
        }
    }
    
    private func requested() {
        Task {
            await signaler.sendJoin()
            ring()
        }
    }
    
    public func answer() async {
        await updateState(.answered)
    }
    
    private func synthesizeParticipantsState() {
        participants.asObservable()
            .flatMap({ [weak self] participantsArray -> Observable<[CallParticipant]> in
                guard let self else { return .never() }
                
                let observablesArray = participants.value.map { $0.state.asObservable().distinctUntilChanged() }
                return Observable.combineLatest(observablesArray)
                    .map({ [weak participants] _ in
                        participants?.value ?? []
                    })
            })
            .subscribe(onNext: { [weak self] participants in
                // Any participant has changed its state
                guard let self else { return }
                
//                participants.getEndedIds().forEach { participantId in
//                    self.webRTCClient.removeConnection(userId: participantId)
//                }
                
                Task {
                    if let endReason = participants.isCallEnded() {
                        await self.end(reason: endReason, publish: false)
                    } else if participants.atLeastOneIsConnected() {
                        await self.updateState(.connected)
                    } else if ((self.startMode == .answer || self.startMode == .requested) && self.state.value == .ringing) ||
                                (self.startMode == .start && participants.atLeastOneIsRinging() && self.connectedAt.value == nil) {
                        await self.updateState(.ringing)
                    } else if participants.isNobodyConnected() {
                        await self.updateState(.connecting)
                    }
                }
            })
            .disposed(by: bag)
    }
    
    public func end(reason: EndReason) async {
        await end(reason: reason, publish: true)
    }
    
    /// If **publish** is true the end reason is originated locally, therefore it must be signaled to other peers
    @CallActor
    func end(reason: EndReason, publish: Bool, closeCallKit: Bool = false) async {
        #if !targetEnvironment(simulator)
        await rtcClient.closeAllConnections()
        #endif
        
        if publish {
            switch reason {
            case .declined:
                defer {
                    participants.value.forEach { participant in
                        setParticipantEnded(participant.id, reason: .terminated)
                    }
                }
                signaler.sendEnd(endReason: .declined)
            default:
                signaler.sendEnd()
            }
        }
        
        if closeCallKit {
            self.isCallKitClosed = true
            if await Client.application?.applicationState == .background {
                updateState(.ended(reason: reason))
            }
        } else {
            updateState(.ended(reason: reason))
        }
    }
    
    @CallActor
    public func close() {
        Task {
            try await Task.sleep(nanoseconds: 50_000_000)
            
            Task { @CallActor in
                updateState(.closed)
            }
        }
    }
    
    public func sendJoinRequest(to participant: CallParticipant) {
        Task {
            signaler.sendJoinRequest(toPeer: participant.id)
            await participant.setRequested()
        }
    }
    
    @CallActor
    private func updateState(_ state: State) {
        switch state {
        case .ended(_):
            // Don't update if already ended with a specific reason (= non terminated)
            if case let .ended(r) = self.state.value, r != .terminated {
                return
            }
        default:
            break
        }
        _state.accept(state)
    }
    
    // MARK: - Update participants
    
    /// Take the remote updates for participants, check if they are changed compared to current, and update current if so.
    private func driveParticipantsUpdate() {
        signaler.participantsObservable
            .withLatestFrom(participants.asObservable()) { [weak self] updated, current -> [CallParticipant]? in
                guard let callManager = self?.callManager else { return nil }
                let updatedIds = updated.compactMap({ $0["jid"] })
                let currentIds = current.map(\.id)
                let diff = diffIterative(currentIds, updatedIds, with: ==)
                let addedParticipants = diff.inserted.compactMap { id in
                    if let info = updated.first(where: { $0["jid"] == id }) {
                        return callManager.makeCallParticipant(info: info)
                    }
                    return nil
                }
                return addedParticipants.isEmpty ? nil : addedParticipants
            }
            .unwrap()
            .subscribe(onNext: { [weak self] updated in
                guard let self else { return }
                Task { @CallActor [weak self] in
                    guard let self else { return }
                    _participants.accept(participants.value + updated)
                }
            })
            .disposed(by: bag)
    }
    
    public func addParticipants(_ participantsToAdd: [CallParticipant]) {
        let current = participants.value
            .filter { p in
                participantsToAdd.contains(where: { $0.id == p.id }) == false
            }
        
        guard current.count + participantsToAdd.count <= KMaxParticipantsInConferenceCall else {
            return
        }
        
        _participants.accept(current + participantsToAdd)
        
        let ids = participantsToAdd.map({ $0.id })
        
        signaler.addParticipants(ids)
    }
    
    // MARK: - Reconnection
    
    private func detectPeerReconnection() {
        let problematicStates: Set<RTCPeerConnectionState> = [.disconnected, .failed, .closed]
        let debounceInterval: RxTimeInterval = .seconds(1)
        let scheduler = SerialDispatchQueueScheduler(qos: .default)
        
        rtcClient.onConnectionStateChanged
            .distinctUntilChanged({ v0, v1 -> Bool in
                v0.0 == v1.0 && v0.1 == v1.1
            })
            .filter { _, state in
                problematicStates.contains(state)
            }
            .flatMap { [weak self] peerId, _ -> Observable<String> in
                guard let self else { return .never() }
                return signaler.joinedPeersObservable
                    .filter { $0.contains(peerId) }
                    .map { _ in peerId }
                    .take(1)
            }
            .groupBy { $0 }
            .flatMap { group in
                group.debounce(debounceInterval, scheduler: scheduler)
            }
            .subscribe(onNext: { [weak self] peerId in
                Task { [weak self] in
                    guard let self else { return }
                    if me.id < peerId,
                       await signaler.getConnectedPeers().contains(peerId),
                       await self.beginReconnection(for: peerId) {
                        Logger.calls.debug("Peer \(peerId) in problematic state, attempting reconnection")
                        signaler.sendReconnect(toPeer: peerId)
                        await rtcClient.remakeConnection(forPeer: peerId)
                        await conveyOffersForParticipants([peerId])
                        await self.endReconnection(for: peerId)
                    }
                }
            })
            .disposed(by: bag)
    }
    
    private func drivePeerReconnection() {
        signaler.reconnectingParticipantObservable
            .subscribe(onNext: { [weak self] id in
                Task { [weak self] in
                    guard let self else { return }
                    guard await self.beginReconnection(for: id) else { return }
                    await rtcClient.remakeConnection(forPeer: id)
                    await conveyOffersForParticipants([id])
                    await self.endReconnection(for: id)
                }
            })
            .disposed(by: bag)
    }

    private func observeNegotiationSignalEvents() {
        signaler.signalEventUpdates
            .subscribe(onNext: { [weak self] event in
                self?.handleNegotiationSignalEvent(event)
            })
            .disposed(by: bag)
    }

    private func handleNegotiationSignalEvent(_ event: SignalEvent) {
        guard event.direction == .outgoing,
              (event.event == "offer" || event.event == "answer"),
              let peer = event.data.first as? String else { return }

        switch event.status {
        case .acknowledged:
            Task { [weak self] in
                await self?.resetNegotiationFailures(for: peer)
            }
        case .failed(_):
            Task { [weak self] in
                await self?.scheduleNegotiationRecovery(for: peer, event: event.event)
            }
        default:
            break
        }
    }
    
    // MARK: - Audio/Video
    
    func applyAudioMuted(_ muted: Bool) {
        _isAudioMuted.accept(muted)
    }
    
    public func setAudioMuted(_ muted: Bool) {
        callManager?.callProvider.mute(self, muted: muted) { _ in }
    }
    
    public func setVideoEnabled(_ enabled: Bool) {
        _isVideoEnabled.accept(enabled)
    }
    
    public func toggleCamera() {
        Task { @CallActor in
            rtcClient.switchCamera()
        }
    }
    
    private func driveAudioMuted() {
        isAudioMuted.asObservable()
            .distinctUntilChanged()
            .skip(while: { $0 == false })
            .observe(on: ConcurrentDispatchQueueScheduler(qos: .background))
            .subscribe(onNext: { [weak self] muted in
                guard let self else { return }
                rtcClient.setAudio(enabled: !muted)
                signaler.sendAudioEnabled(!muted)
            })
            .disposed(by: bag)
    }
    
    private func driveLocalVideo() {
        // Create the main video state observable
        let videoStateObservable = Observable.combineLatest(
            isVideoEnabled.asObservable(), 
            videoPermission.asObservable()
        )
        .distinctUntilChanged({ "\($0.0.hashValue)\($0.1.hashValue)" })
        .observe(on: ConcurrentDispatchQueueScheduler(qos: .background))
        
        // Subscribe to changes that happen after connection is established
        videoStateObservable
            .skip(until: signaler.socketClientObservable
                .filter({ $0 == .connected })
                .take(1)
            )
            .subscribe(onNext: { [weak self] isVideoEnabled, videoPermission in
                self?.handleVideoStateChange(isVideoEnabled: isVideoEnabled, videoPermission: videoPermission)
            })
            .disposed(by: bag)
        
        // Also handle the initial state once connected (for pre-enabled video)
        signaler.socketClientObservable
            .filter({ $0 == .connected })
            .take(1)
            .subscribe(onNext: { [weak self] _ in
                guard let self else { return }
                // Handle initial video state
                self.handleVideoStateChange(isVideoEnabled: self.isVideoEnabled.value, videoPermission: self.videoPermission.value)
            })
            .disposed(by: bag)
    }
    
    private func handleVideoStateChange(isVideoEnabled: Bool, videoPermission: VideoPermission) {
        Task { [weak self] in
            guard let self else { return }
            if isVideoEnabled {
                await rtcClient.startLocalVideo()
                if videoPermission == .enabled {
                    signaler.sendCameraEnabled(isVideoEnabled)
                }
            } else {
                rtcClient.stopLocalVideo()
                signaler.sendCameraEnabled(isVideoEnabled)
            }
        }
    }
    
    /// Tell newly connected peers if audio and video are enabled
    private func driveSignalingToConnectedPeers() {
        Observable.concat(.just([]), signaler.connectedPeersObservable)
            .pairwise()
            .map({ (prev, curr) in
                diffIterative(Array(prev), Array(curr), with: ==).inserted
            })
            .subscribe(onNext: { [weak self] peers in
                guard let self, !peers.isEmpty else { return }
                signaler.sendAudioEnabled(!isAudioMuted.value, toPeers: peers)
                signaler.sendCameraEnabled(isVideoEnabled.value, toPeers: peers)
            })
            .disposed(by: bag)
    }
    
    /// When enabling videocall pass to speaker if no other device is available
    private func driveSpeakerOnVideocall() {
        Observable.combineLatest(videoPermission.asObservable(), isAudioSessionEnabled.asObservable(), state.asObservable())
            .take(while: { $0 != .enabled || !$1 || $2 != .connected })
            .subscribe(onCompleted: { [weak self] in
                guard let self else { return }
                if AudioManager.shared.isExternalInputAvailable() {
                    AudioManager.shared.setPreferredInput()
                } else {
                    DispatchQueue.global().asyncAfter(deadline: .now() + 0.5) {
                        self.rtcClient.speakerOn()
                    }
                }
            })
            .disposed(by: bag)
    }
    
    // MARK: Video permission
    
    public func acceptVideo() {
        Task { @CallActor in
            signaler.acceptVideo()
            setVideoPermission(.enabled)
        }
    }
    
    public func declineVideo() {
        Task { @CallActor in
            signaler.declineVideo()
            setVideoPermission(.declined)
        }
    }
    
    func setVideoPermission(_ val: VideoPermission) {
        _videoPermission.accept(val)
    }
    
    func driveVideoPermissionRequest() {
        // Ask for video if the call is not yet a videocall, when local video is turned on
        Observable.combineLatest(isVideoEnabled.asObservable(), videoPermission.asObservable())
            .take(while: { (_, videoPermission) in
                videoPermission != .enabled
            })
            .distinctUntilChanged({ $0.0 })
            .observe(on: ConcurrentDispatchQueueScheduler(qos: .default))
            .subscribe(onNext: { [weak self] (isVideoEnabled, videoPermission) in
                guard let self else { return }
                if videoPermission == .disabled {
                    if isVideoEnabled {
                        if Call.mustRequestVideo {
                            signaler.requestVideoPermission()
                            setVideoPermission(.sentRequest)
                        } else {
                            setVideoPermission(.enabled)
                        }
                    }
                }
            })
            .disposed(by: bag)
    }
    
    func driveAcceptedVideoPermission() {
        videoPermission.asObservable()
            .take(while: { $0 != .enabled })
            .subscribe(onCompleted: { [weak self] in
                self?._isVideoEnabled.accept(true)
            })
            .disposed(by: bag)
    }
    
    func driveDeclinedVideoPermission() {
        // Disable local video on declined (by me or by peer)
        videoPermission.asObservable()
            .take(while: { $0 != .enabled })
            .filter({ $0 == .declined })
            .subscribe(onNext: { [weak self] _ in
                guard let self else { return }
                _isVideoEnabled.accept(false)
                _videoPermission.accept(.disabled)
            })
            .disposed(by: bag)
    }
    
    // MARK: - Update participants state
    
    @CallActor
    func setParticipantRinging(_ id: String) {
        guard let participant = getParticipant(byId: id) else { return }
        participant.setRinging()
    }
    
    @CallActor
    func setParticipantEnded(_ id: String, reason: EndReason) {
        guard let participant = getParticipant(byId: id) else { return }
        participant.setEnded(reason: reason)
    }
    
    @CallActor
    func updateParticipant(_ id: String, state: RTCPeerConnectionState) {
        guard let participant = getParticipant(byId: id) else { return }
        participant.setPeerState(state)
    }
    
    @CallActor
    private func getParticipant(byId id: String) -> CallParticipant? {
        participants.value.first(where: { $0.id == id })
    }
    
    // MARK: - Audio
    
    private func prepareAudio() {
        rtcClient.setAudio(enabled: !isAudioMuted.value)
        
        rtcClient.onConnectionStateChanged
            .filter { $0.state == .new }
            .subscribe(onNext: { _ in
                // Check if the current audio route is already forced to speaker. In that case,
                // register a pending restore with the `AudioManager` so that, if the system
                // automatically resets the route during the connection setup, we can re-apply
                // the override at the next route change.
                let audioSession = AVAudioSession.sharedInstance()
                if audioSession.currentRoute.outputs.contains(where: { $0.portType == .builtInSpeaker }) {
                    AudioManager.shared.registerPendingSpeakerOverride()
                }
            })
            .disposed(by: bag)
    }
    
    // MARK: - Connection map
    
    private func trackConnectionStates() {
        signaler.socketClientObservable
            .subscribe(onNext: { [weak self] status in
                self?.connectionMap?.update(serverStatus: status)
            })
            .disposed(by: bag)
        
        signaler.connectedPeersObservable
            .subscribe(onNext: { [weak self] peers in
                guard let self, let connectionMap else { return }
                
                let peersWithoutMe = peers.filter { $0 != self.me.id }
                let allIds = connectionMap.map.value.keys
                
                peersWithoutMe.forEach {
                    connectionMap.update($0, server: true)
                }
                for id in allIds {
                    if !peersWithoutMe.contains(id) {
                        connectionMap.update(id, server: false)
                    }
                }
            })
            .disposed(by: bag)
        
        rtcClient.onConnectionStateChanged
            .subscribe(onNext: { [weak self] id, peerState in
                self?.connectionMap?.update(id, peer: peerState)
            })
            .disposed(by: bag)
        
        rtcClient.onSignalingStateChanged
            .subscribe(onNext: { [weak self] id, signalingState in
                self?.connectionMap?.update(id, signaling: signalingState)
            })
            .disposed(by: bag)
        
        rtcClient.onIceStateChanged
            .subscribe(onNext: { [weak self] id, iceState in
                self?.connectionMap?.update(id, ice: iceState)
            })
            .disposed(by: bag)
        
        rtcClient.onIceGatheringStateChanged
            .subscribe(onNext: { [weak self] id, iceGatheringState in
                self?.connectionMap?.update(id, iceGathering: iceGatheringState)
            })
            .disposed(by: bag)
        
        rtcClient.bandwidthStats
            .subscribe(onNext: { [weak self] stats in
                self?.connectionMap?.update(stats.peerId, bandwidth: stats)
            })
            .disposed(by: bag)
        
        rtcClient.iceConnectionInfo
            .subscribe(onNext: { [weak self] info in
                self?.connectionMap?.update(info.peerId, iceInfo: info)
            })
            .disposed(by: bag)
    }
    
    // MARK: - Debug
    
    public func disconnectSignaler() {
        signaler.debugDisconnect()
    }
    
    public func reconnectSignaler() {
        signaler.debugReconnect()
    }
    
    public func forceDisconnectRTC() {
        Task { @CallActor in
            await rtcClient.closeAllConnections()
        }
    }
}

extension Call: Equatable {
    public static func == (lhs: Call, rhs: Call) -> Bool {
        lhs.uuid == rhs.uuid
    }
}
