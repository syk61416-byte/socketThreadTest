package com.example.multidemo;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/**
 * WebSocket 설정 클래스
 *
 * 브라우저가 ws://서버주소/ws 로 접속하면
 * BridgeWsHandler 가 그 연결을 담당하도록 등록한다.
 */
@Configuration
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {

	private final BridgeWsHandler wsHandler;

	// Spring이 BridgeWsHandler 빈을 자동으로 주입해준다
	public WebSocketConfig(BridgeWsHandler wsHandler) {
		this.wsHandler = wsHandler;
	}

	@Override
	public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
		// "/ws" 경로로 WebSocket 접속 시 wsHandler가 처리
		// setAllowedOrigins("*") : CORS 허용 (모든 출처 허용)
		registry.addHandler(wsHandler, "/ws").setAllowedOrigins("*");
	}
}
