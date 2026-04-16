package com.example.multidemo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.*;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * WebSocket 핸들러 (브라우저 ↔ 서버 간 중계)
 *
 * 역할:
 *  - 브라우저의 WebSocket 연결/해제를 관리
 *  - 브라우저에서 보낸 명령을 TCP 리더기로 전달
 *  - TCP 리더기에서 받은 데이터를 브라우저로 전달 (broadcast)
 *
 * 흐름:
 *  브라우저 --[WS 접속]--> afterConnectionEstablished()
 *  브라우저 --[명령 전송]--> handleTextMessage() --> tcp.sendLine()
 *  TCP 리더기 --[데이터 수신]--> broadcast() --> 브라우저
 */
@Component
public class BridgeWsHandler extends TextWebSocketHandler {

	private static final Logger log = LoggerFactory.getLogger(BridgeWsHandler.class);

	private final TcpBridgeService tcp;

	// 현재 접속 중인 브라우저 WebSocket 세션 목록
	/*
	* Set : 중복 없는 목록 (List랑 비슷한데 중복 불가)
	* ConcurrentHashMap.newKeySet() :
	* ConcurrentHashMap 의 static 메서드, 멀티스레드 환경에서 안전한 Set
	* Java에 ConcurrentHashSet은 없습니다. 대신 ConcurrentHashMap에서 Key만 쓰는 Set을 만들어주는 newKeySet()을 제공합니다:
	* */
	// (여러 브라우저가 동시에 접속/해제할 수 있으므로)
	private final Set<WebSocketSession> sessions = ConcurrentHashMap.newKeySet();

	public BridgeWsHandler(TcpBridgeService tcp) {
		this.tcp = tcp;
		// TCP 서비스에 broadcaster(콜백 함수)를 등록
		// TCP 리더기에서 데이터가 오면 tcp 서비스가 이 broadcast() 메서드를 호출해서
		// 접속 중인 모든 브라우저에게 데이터를 전달한다
		// this::broadcast는 메서드 참조 문법인데, 람다로 풀면 (msg) -> this.broadcast(msg)와 완전히 동일합니다
		/**
		 * tcp.setBroadcaster(this::broadcast);             // 메서드 참조
		 * tcp.setBroadcaster((msg) -> this.broadcast(msg)); // 람다 (동일)
		 * tcp.setBroadcaster(msg -> System.out.println(msg)); // 이것도 가능
		 * tcp.setBroadcaster(System.out::println);            // 이것도 동일
		 */
		this.tcp.setBroadcaster(this::broadcast);
	}

	/**
	 * 브라우저가 WebSocket 으로 접속했을 때 호출
	 */
	@Override
	public void afterConnectionEstablished(WebSocketSession session) throws Exception {
		// 새 브라우저 세션을 목록에 추가
		sessions.add(session);
		log.info("WS 연결됨: sessionId={}, 현재 세션 수={}", session.getId(), sessions.size());

		// 접속 환영 메시지 전송
		session.sendMessage(new TextMessage("{\"type\":\"info\",\"msg\":\"WS 연결됨\"}"));

		// 현재 TCP 연결된 리더기 목록 전송 (브라우저가 어떤 리더기에 명령할 수 있는지 알 수 있게)
		session.sendMessage(new TextMessage(tcp.buildConnectedDeviceListJson()));

		// TCP 연결 상태 요약 전송 (예: "CONNECTED 3/30 [reader-1, reader-2, reader-3]")
        session.sendMessage(new TextMessage(
                "{\"type\":\"info\","
                + "\"msg\":\"TCP 상태: " + tcp.tcpStatusSummary() + "\"}"));

		// 명령 전송 형식 안내
        session.sendMessage(new TextMessage(
                "{\"type\":\"info\","
                + "\"msg\":\"명령 형식: deviceId|CMD (예: reader-1|:alive)\"}"));
	}

	/**
	 * 브라우저에서 WebSocket 으로 메시지(명령)를 보냈을 때 호출
	 *
	 * 메시지 형식: "reader-1|:alive"
	 *   앞부분(|기준 왼쪽) = 리더기 ID
	 *   뒷부분(|기준 오른쪽) = TCP로 보낼 명령
	 */
	@Override
	protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
		String payload = message.getPayload(); // 브라우저가 보낸 메시지 원문
		log.info("WS 메시지 수신: sessionId={}, payload={}", session.getId(), payload);

		// '|' 구분자 위치 찾기
		int idx = payload.indexOf('|');

		// 구분자가 없거나 위치가 잘못된 경우 에러 반환
		if (idx <= 0 || idx >= payload.length() - 1) {
			session.sendMessage(new TextMessage("{\"type\":\"error\",\"msg\":\"형식 오류: deviceId|CMD\"}"));
			return;
		}

		// "reader-1|:alive" → deviceId="reader-1", cmd=":alive"
		String deviceId = payload.substring(0, idx).trim();
		String cmd = payload.substring(idx + 1).trim();

		// ALL이면 연결된 모든 리더기로 전송
		if ("ALL".equalsIgnoreCase(deviceId)) {
			log.info("전체 전송: cmd={}", cmd);
			tcp.sendLineAll(cmd);
		} else {
			tcp.sendLine(deviceId, cmd);
		}
	}

	/**
	 * 브라우저가 WebSocket 연결을 끊었을 때 호출
	 */
	@Override
	public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
		sessions.remove(session); // 세션 목록에서 제거
		log.info("WS 연결 해제: sessionId={}, status={}, 남은 세션 수={}", session.getId(), status, sessions.size());
	}

	/**
	 * 현재 접속 중인 모든 브라우저에게 JSON 메시지를 전송
	 * TCP 리더기에서 데이터가 오면 TcpBridgeService가 이 메서드를 호출한다
	 */
	private void broadcast(String json) {
		// sessions = {브라우저A, 브라우저B, 브라우저C}
		for (WebSocketSession s : sessions) {
			try {
				if (s.isOpen()) // 세션이 아직 열려있을 때만 전송
					/*
					* TextMessage() : Spring WebSocket 에서 제공하는 클래스
					* 문자열을 WebSocket 메시지 형식으로 감싸는 것
					*/
					/*
					* s.sendMessage(new TextMessage(json))
					* s = WebSocketSession (브라우저와의 연결)
					* sendMessage() = 그 브라우저로 전송
					*   문자열
					*	  ↓
					*  WebSocket 프레임으로 포장 (헤더 + 데이터)
					*	  ↓
					*  브라우저로 전송
					*	  ↓
					*  브라우저 JS 에서 수신
					*/
					s.sendMessage(new TextMessage(json));
			} catch (Exception ignored) {
				// 전송 실패해도 다른 세션에 영향 없도록 무시
			}
		}
	}
}
