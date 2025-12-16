//
//  CallAPI.swift
//  MessageniusCore
//
//  Created by Francesco Cosentino on 06/10/23.
//

import Parse

class CallAPI {
    
    static func startParameters(participants: [String], audioOnly: Bool, name: String?, avatar: String?,
                                conversationType: Int?, conversationId: String?) -> [String: Any] {
        var params = [
            "participants": participants.map({ $0.withoutDomain }).joined(separator: ","),
            "audioOnly": audioOnly,
            "name": name ?? ""] as [String : Any]
        if let avatar {
            params["avatar"] = avatar
        }
        if let conversationType {
            params["conversationType"] = conversationType
        }
        if let conversationId {
            params["conversationId"] = conversationId
        }
        return params
    }
    
    static func fetchCalls(roomIds: [String]) async throws -> [PFObject] {
        let q = PFQuery(className: "RTCCall")
        q.whereKey("roomId", containedIn: roomIds)
        let objects = try q.findObjects()
        return objects
    }
    
    static func startCall(roomId: String, participants: [String], audioOnly: Bool, name: String?, avatar: String?,
                          conversationType: Int?, conversationId: String?,
                          completion: @escaping (PFObject?, Error?) -> ()) {
        var params = [
            "roomId": roomId,
            "participants": participants.map({ $0.withoutDomain }).joined(separator: ","),
            "audioOnly": audioOnly,
            "name": name ?? ""] as [String : Any]
        if let avatar {
            params["avatar"] = avatar
        }
        if let conversationType {
            params["conversationType"] = conversationType
        }
        if let conversationId {
            params["conversationId"] = conversationId
        }
        
        PFCloud.callFunction(inBackground: "RTCStartCall", withParameters: params) { object, error in
            completion(object as? PFObject, error)
        }
    }
    
    static func editParticipants(callId: String, participantsToAdd: [String] = [], participantsToRemove: [String] = [],
                                 completion: @escaping (Error?) -> ()) {
        let params = [
            "callId": callId,
            "participantsToAdd": participantsToAdd.joined(separator: ","),
            "participantsToRemove": participantsToRemove.joined(separator: ",")
        ] as [String : Any]
        
        PFCloud.callFunction(inBackground: "editParticipants", withParameters: params) { _, error in
            completion(error)
        }
    }
}
