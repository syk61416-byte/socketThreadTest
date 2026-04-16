package com.example.multidemo;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.Charset;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.concurrent.ConcurrentHashMap;

/**
 * TCP 브리지 서비스 (RFID 리더기 다중 연결 관리)
 *
 * 역할:
 *  - 설정된 리더기 목록에 TCP로 접속
 *  - 리더기 1대당 전담 스레드를 생성하여 독립적으로 관리
 *  - 수신 데이터를 브라우저(WebSocket)로 중계
 *  - 브라우저 명령을 리더기로 전달
 *  - 연결이 끊기면 자동으로 재연결 시도
 *
 * 구조:
 *  TcpBridgeService
 *    ├── DeviceConfig   : 리더기 접속 정보 (id, host, port)
 *    └── DeviceClient   : 리더기 1대의 연결 상태와 통신 루프
 */
@Service
public class TcpBridgeService {

	private static final Logger log = LoggerFactory.getLogger(TcpBridgeService.class);

	// ============================================================
	// 리더기 접속 정보 (id, host, port)
	// ============================================================
	private static class DeviceConfig {
		final String id;   // 리더기 식별자 (예: "reader-1")
		final String host; // 리더기 IP 주소
		final int port;    // 리더기 포트 번호

		DeviceConfig(String id, String host, int port) {
			this.id = id;
			this.host = host;
			this.port = port;
		}
	}

	// 연결할 리더기 목록 (필요 시 추가/제거)
	private final List<DeviceConfig> devices = List.of(
			new DeviceConfig("reader-1",  "192.168.0.131", 20001),
			new DeviceConfig("reader-2",  "192.168.0.131", 20002),
			new DeviceConfig("reader-3",  "192.168.0.131", 20003),
			new DeviceConfig("reader-4",  "192.168.0.131", 20004),
			new DeviceConfig("reader-5",  "192.168.0.131", 20005),
			new DeviceConfig("reader-6",  "192.168.0.131", 20006),
			new DeviceConfig("reader-7",  "192.168.0.131", 20007),
			new DeviceConfig("reader-8",  "192.168.0.131", 20008),
			new DeviceConfig("reader-9",  "192.168.0.131", 20009),
			new DeviceConfig("reader-10", "192.168.0.131", 20010),
			new DeviceConfig("reader-11", "192.168.0.131", 20011),
			new DeviceConfig("reader-12", "192.168.0.131", 20012),
			new DeviceConfig("reader-13", "192.168.0.131", 20013),
			new DeviceConfig("reader-14", "192.168.0.131", 20014),
			new DeviceConfig("reader-15", "192.168.0.131", 20015),
			new DeviceConfig("reader-16", "192.168.0.131", 20016),
			new DeviceConfig("reader-17", "192.168.0.131", 20017),
			new DeviceConfig("reader-18", "192.168.0.131", 20018),
			new DeviceConfig("reader-19", "192.168.0.131", 20019),
			new DeviceConfig("reader-20", "192.168.0.131", 20020),
			new DeviceConfig("reader-21", "192.168.0.131", 20021),
			new DeviceConfig("reader-22", "192.168.0.131", 20022),
			new DeviceConfig("reader-23", "192.168.0.131", 20023),
			new DeviceConfig("reader-24", "192.168.0.131", 20024),
			new DeviceConfig("reader-25", "192.168.0.131", 20025),
			new DeviceConfig("reader-26", "192.168.0.131", 20026),
			new DeviceConfig("reader-27", "192.168.0.131", 20027),
			new DeviceConfig("reader-28", "192.168.0.131", 20028),
			new DeviceConfig("reader-29", "192.168.0.131", 20029),
			new DeviceConfig("reader-30", "192.168.0.131", 20030)
	);

	// 리더기 통신 인코딩 (리더기가 다른 인코딩이면 변경)
	private final Charset charset = Charset.forName("UTF-8");

	// ============================================================
	// Heartbeat 설정
	// 리더기가 살아있는지 주기적으로 확인하는 핑/퐁 메커니즘
	// ============================================================
	private final long HEARTBEAT_INTERVAL_MS = 5000;  // 5초마다 핑 전송
	private final long HEARTBEAT_TIMEOUT_MS  = 15000; // 15초간 응답 없으면 연결 끊김으로 판단
	// 리더기 규약에 맞는 핑 명령어로 변경 (예: "PING", "STATUS?", "VER?")
	private final String HEARTBEAT_CMD = ":alive";

	// ============================================================
	// 리더기별 DeviceClient 관리 Map (id → DeviceClient)
	// ConcurrentHashMap : 멀티스레드 환경에서 안전한 Map
	// ============================================================
	private final ConcurrentHashMap<String, DeviceClient> clients = new ConcurrentHashMap<>();

	/**
	 * 앱 시작 시 자동 실행 (@PostConstruct)
	 * Spring이 이 클래스(@Service)를 생성하고 의존성 주입을 다 끝낸 직후에
	 * 자동으로 start() 메서드를 한 번 호출해주는 어노테이션
	 *
	 * 리더기 목록을 순회하며 각각 DeviceClient를 생성하고 전담 스레드를 시작한다
	 */
	@PostConstruct
	public void start() {
		for (DeviceConfig d : devices) {
			DeviceClient c = new DeviceClient(d);
			clients.put(d.id, c);

			// 리더기마다 전담 스레드 생성 (daemon=true : JVM 종료 시 함께 종료)
			// = () -> c.runLoop()
			// 스레드 시작 t.start() 하면 이 함수 runLoop() 실행해라
			Thread t = new Thread(c::runLoop, "tcp-" + d.id); // tcp-reader-1
			t.setDaemon(true); // JVM 종료 시 함께 종료
			t.start(); // 스레드 시작 → runLoop() 순차적으로 실행
		}
	}

	/**
	 * 앱 종료 시 자동 실행 (@PreDestroy)
	 * 모든 TCP 연결을 정리한다
	 */
	@PreDestroy
	public void stop() {
		for (DeviceClient c : clients.values()) {
			try { c.shutdown(); } catch (Exception ignored) { }
		}
		clients.clear();
	}
	// 브라우저로 데이터를 전달하는 콜백 함수
	// 콜백 함수는 전달인자로 다른 함수에 전달되는 함수
	// BridgeWsHandler.broadcast() 가 여기에 등록됨
	// (초기값은 아무것도 안 하는 빈 함수 → 브라우저 연결 전 NPE 방지)
	/**
	 * Consumer 타입 :
	 * 	tcp.setBroadcaster((msg) -> this.broadcast(msg));
	 * 	한줄 요약: TCP 서비스는 데이터 수신만 담당하고, 그걸 어디에 쓸지는 외부에서 결정하게 해서 나중에 변경이 쉬워집니다.
	 *  <String>은 accept()에 들어오는 파라미터 타입
	 */
	/**
	 * 브라우저로 전달하는 콜백 함수 등록
	 * BridgeWsHandler 생성자에서 this::broadcast 를 전달한다
	 */
	private volatile Consumer<String> broadcaster = (s) -> {};
	public void setBroadcaster(Consumer<String> broadcaster) {
		this.broadcaster = broadcaster;
	}

	/**
	 * 특정 리더기의 TCP 연결 상태 확인 (사용안하고 있음)
	 */
	public boolean isTcpAlive(String deviceId) {
		DeviceClient c = clients.get(deviceId);
		return c != null && c.isAlive();
	}

	/**
	 * 전체 TCP 연결 상태 요약 문자열 반환
	 * 예: "CONNECTED 3/30 [reader-1, reader-3, reader-5]"
	 * entrySet() : map 순회 시, key와 value를 한 쌍으로 묶어서 꺼내는 방법
	 */
    public String tcpStatusSummary() {
		int total = clients.size(); // 장비 총수량
		List<String> alive = new ArrayList<>(); // 연결된 장비이름 리스트
		for (var e : clients.entrySet()) {
			if (e.getValue().isAlive()) alive.add(e.getKey()); // 살아있으면 리더기 이름 넣기
		}
		return "CONNECTED " + alive.size() + "/" + total + (alive.isEmpty() ? "" : " " + alive); //연결장비/총수량 장비이름 리스트
	}

    /**
     * 브라우저에서 보낸 명령을 특정 리더기 TCP로 전송 (CRLF 자동 부착)
     * @param deviceId 리더기 ID (예: "reader-1")
     * @param line     전송할 명령 문자열
     */
    public void sendLine(String deviceId, String line) throws IOException {
        DeviceClient c = clients.get(deviceId);
        if (c == null) throw new IOException("unknown deviceId: " + deviceId);
        c.sendLine(line);
    }

    /**
     * 연결된 모든 리더기에 명령 전송
     */
    public void sendLineAll(String line) {
        for (var entry : clients.entrySet()) {
            DeviceClient c = entry.getValue();
            if (c.isAlive()) {
                try {
                    c.sendLine(line);
                } catch (IOException e) {
                    log.warn("전체 전송 중 실패: device={}, reason={}", entry.getKey(), e.getMessage());
                }
            }
        }
    }


	// ============================================================
	// 리더기 1대를 담당하는 내부 클래스
	// 각 인스턴스가 독립적인 소켓과 스레드 루프를 가진다
	// ============================================================
	private class DeviceClient {
		final DeviceConfig cfg; // 이 클라이언트가 담당하는 리더기 정보

		/**
		 * volatile : 여러 스레드에서 같은 변수를 읽고 쓸 때 CPU 캐시 대신
		 *            메인 메모리를 직접 사용하게 해서 항상 최신값을 보장한다
		 *
		 * 이 클래스에서 스레드가 2개 동시에 접근:
		 *  1. 전담 스레드 (readLoop, heartbeat)
		 *  2. 브라우저 요청 스레드 (sendLine 호출)
		 */
		volatile Socket socket;
		volatile InputStream in;
		volatile OutputStream out;

		// 마지막으로 TCP 데이터를 수신한 시각 (heartbeat timeout 판단용)
		private volatile long lastRxAt = 0L;

		// false 로 바꾸면 runLoop 가 종료됨 (shutdown() 호출 시)
		private volatile boolean running = true;

		DeviceClient(DeviceConfig cfg) {
			this.cfg = cfg;
		}

		/**
		 * 소켓이 살아있는지 확인
		 */
		boolean isAlive() {
			// return 조건체크 중 끊기는상황으로 NPE 발생을 방지하기 위해 소켓상태 복사
			Socket s = socket;
			return s != null && s.isConnected() && !s.isClosed();
		}

		/**
		 * 연결 종료 요청 (앱 종료 시 호출)
		 */
		void shutdown() {
			running = false;
			closeQuietly();
		}

		/**
		 * 전담 스레드의 메인 루프
		 * connect → readLoop → (끊기면) 재연결 을 반복한다
		 */
		void runLoop() {
			while (running) {
				try {
					connect();   // TCP 연결 시도
					readLoop();  // 연결 유지하며 데이터 수신 (연결이 끊길 때까지 여기에 머문다), 예외발생 throw 여기서 실시
				} catch (Exception e) {
					// 연결 실패 또는 수신 중 오류 → 재연결 대기 후 다시 시도
					log.warn("TCP 끊김/재연결 대기: device={}, reason={}", cfg.id, e.getMessage());
					pushInfo(cfg.id, "TCP 끊김/재연결 대기: " + e.getMessage());
					closeQuietly();
					sleep(800); // 800ms 후 재연결 시도
				}
			}
		}

		/**
		 * 리더기에 TCP 연결
		 * - 연결 타임아웃: 3초
		 * - 수신 타임아웃: 1초 (readLoop에서 1초마다 깨어나 heartbeat 체크 가능하게)
		 */
		private void connect() throws IOException {
			Socket s = new Socket();
			s.connect(new InetSocketAddress(cfg.host, cfg.port), 3000); // TCP 연결시도, 3초 안에 연결 안되면 예외

			// setSoTimeout(1000): read()가 1초 동안 데이터 없으면 SocketTimeoutException 발생
			// → 예외를 catch해서 무시하고 heartbeat 체크를 할 수 있게 된다
			// (0으로 설정하면 데이터 올 때까지 영원히 블로킹되어 heartbeat 체크 불가)
			s.setSoTimeout(1000);
			
			// s를 먼저 쓰는 이유는, 연결 실패 시 this.socket을 건드리지 않기 위해서
			this.socket = s; // 연결 완료된 소켓을 필드에 저장
			/**
			 * 스트림 : 바이트1개마다 OS 시스템 콜 발생
			 * 버퍼 : 한번에 저장 후 부분부분 읽어들임
			 * 스트림을 버퍼로 감싸서 읽기 위해 
			 * */
			this.in  = new BufferedInputStream(s.getInputStream()); // InputStream
			this.out = new BufferedOutputStream(s.getOutputStream());

			/**
			 * in.read() 호출
			 *     ↓
			 * 실제 객체가 BufferedInputStream 이므로
			 * BufferedInputStream.read() 실행
			 *     ↓
			 * 버퍼에 데이터 없으면 → s.getInputStream().read() 호출해서 OS에서 가져옴
			 * 버퍼에 데이터 있으면 → 버퍼에서 꺼내서 반환
			 * */
			lastRxAt = System.currentTimeMillis(); // 연결 시각을 마지막 수신 시각으로 초기화
			log.info("TCP 연결됨: device={}, host={}:{}", cfg.id, cfg.host, cfg.port);
			pushInfo(cfg.id, "TCP 연결됨: " + cfg.host + ":" + cfg.port);
			broadcastDeviceList(); // 브라우저에 연결된 리더기 목록 갱신 전송, broadcaster.accept()
		}

		/**
		 * TCP 수신 루프
		 *
		 * 리더기 통신 프로토콜: CRLF(\r\n) 기반 텍스트 프레임
		 * → 바이트를 하나씩 읽어서 \r\n 이 오면 한 프레임 완성으로 처리
		 *
		 * 1초마다 SocketTimeoutException 이 발생하는데,
		 * catch해서 무시하고 heartbeat 체크를 수행한다
		 */
		private void readLoop() throws IOException {
			// 수신 버퍼 담는 곳 (this.in  = new BufferedInputStream(s.getInputStream());)
			ByteArrayOutputStream buf = new ByteArrayOutputStream(256);
			int prev = -1;         // 직전에 읽은 바이트 (CRLF 감지용)
			long lastHbAt = 0L;    // 마지막으로 heartbeat 를 보낸 시각

			while (running) {
				try {
					// 바이트 1개 읽기
					// - 데이터가 오면: 해당 바이트 값 반환
					// - 1초 동안 데이터 없으면: SocketTimeoutException 발생
					// - 상대방이 연결을 끊으면: -1 반환
					/*
					*	runLoop() → connect() → in 저장 → readLoop() → in 참조 순서로 실행
					*
					*  Socket
					*	↓ getInputStream()
					*  InputStream (날것 스트림, 버퍼 없음)
					*	↓ BufferedInputStream 으로 감싸기
					*  BufferedInputStream (버퍼 있음)
					*	↓ this.in 에 저장
					*	↓ readLoop() 에서 in.read() 로 읽기
					*
					* */
					int b = in.read(); // InputStream  in.read()가 블로킹이라서 데이터 올 때까지 기다리고, 통과해야 lastRxAt이 갱신
					if (b == -1) throw new EOFException("remote closed"); // 상대방이 연결을 끊음

					// ByteArrayOutputStream.write(int)가 알아서 하위 8비트만 씀
					buf.write(b);                             // 버퍼에 추가
					lastRxAt = System.currentTimeMillis();     // 수신 시각 갱신

					// CRLF 감지: 직전 바이트가 \r 이고 현재 바이트가 \n 이면 한 프레임 완성
					//  '\r', 13, Carriage Return
					//  '\n', 10, Line Feed
					// (int) == (char→int 자동변환)
					if (prev == '\r' && b == '\n') {
						byte[] frame = buf.toByteArray(); // CRLF 포함된 전체 프레임
						buf.reset();                      // 버퍼 초기화 (다음 프레임 수신 준비)

						// CRLF 2바이트 제거한 순수 데이터
						int len = frame.length;
						byte[] payload = (len >= 2) ? copyOf(frame, len - 2) : new byte[0]; // 뒤의 \r\n 2바이트 제거

						/*
						*   byte[] payload = [0xAC, 0x00]; // 이 바이트가 뭔 글자냐?
						*   new String(payload, "UTF-8")     // → "가"
						*   new String(payload, "EUC-KR")    // → 전혀 다른 문자 or 깨짐
						*   new String(payload, "ISO-8859-1") // → 또 다른 문자
						* */
						String text = new String(payload, charset);
						// 브라우저로 수신 데이터 전송 (텍스트 + HEX 형태)
						log.debug("TCP rx: device={}, text={}", cfg.id, text);
						pushJson(cfg.id, "rx", text, bytesToHex(payload, true));
					}

					prev = b; // 현재 바이트를 다음 루프에서 직전 바이트로 사용

				} catch (java.net.SocketTimeoutException timeout) {
					// 1초 동안 데이터 없음 → 정상 (heartbeat 체크를 위해 설정한 타임아웃)
					// 아래 heartbeat 로직에서 필요한 처리를 한다
					log.debug("socket timeout (정상, heartbeat 체크): device={}", cfg.id);
				} catch (Exception e) {
					// 그 외 예외는 상위(runLoop)로 전파하여 재연결 처리
					log.error("TCP 수신 오류: device={}", cfg.id, e);
					throw new IOException(e);
				}

				// ===== Heartbeat 처리 (1초 타임아웃마다 실행됨) =====
				long now = System.currentTimeMillis();

				// 1. 주기적 핑 전송 (태그 데이터가 없을 때만, 5초마다)
				if (now - lastRxAt >= HEARTBEAT_INTERVAL_MS
						&& now - lastHbAt >= HEARTBEAT_INTERVAL_MS) {
					sendHeartbeat();
					lastHbAt = now;
				}

				// 2. 오랫동안 수신 없으면 연결 끊김으로 판단 → 예외 던져서 재연결
				if (now - lastRxAt >= HEARTBEAT_TIMEOUT_MS) {
					throw new IOException("heartbeat timeout: no rx for " + (now - lastRxAt) + "ms");
				}
			}
		}

		/**
		 * 브라우저에서 보낸 명령을 TCP로 전송
		 *
		 * synchronized : sendLine 과 sendHeartbeat 가 동시에 호출될 수 있으므로
		 *                한 번에 하나만 실행되게 잠금 → 데이터가 섞이는 것 방지
		 */
		synchronized void sendLine(String line) throws IOException {
            if (!isAlive()) throw new IOException("TCP not connected");

			// \r, \n 이 명령 중간에 있으면 프레임이 깨지므로 제거
            String safe = line.replace("\r", "").replace("\n", "");
            byte[] payload = safe.getBytes(charset);

			// TCP 전송: 명령 + CRLF
            out.write(payload);
            out.write('\r');
            out.write('\n');
            out.flush(); // BufferedOutputStream 은 flush() 해야 실제로 전송됨

			// 브라우저에 송신 내용 표시 (텍스트 + HEX)
            pushJson(cfg.id, "tx", safe, bytesToHex(payload, true));
		}

		/**
		 * Heartbeat(핑) 전송
		 * sendLine 과 동시에 실행 방지를 위해 synchronized
		 */
		private synchronized void sendHeartbeat() throws IOException {
			if (!isAlive()) throw new IOException("TCP not connected");

			byte[] payload = HEARTBEAT_CMD.getBytes(charset);
			out.write(payload); // OutputStream, this.out = new BufferedOutputStream(s.getOutputStream());
			out.write('\r');
			out.write('\n');
			out.flush();// 버퍼에 담긴 것 한번에 전송

			// 브라우저에 heartbeat 송신 표시 (타입: "hb")
			pushJson(cfg.id, "hb", HEARTBEAT_CMD, bytesToHex(payload, false));
		}

		/**
		 * 소켓 및 스트림을 조용히 닫기 (예외 무시)
		 * 연결이 끊겼을 때 자원을 정리하고 브라우저에 목록 갱신을 알린다
		 */
		private void closeQuietly() {
			try { if (in  != null) in.close();     } catch (Exception ignored) {}
			try { if (out != null) out.close();    } catch (Exception ignored) {}
			try { if (socket != null) socket.close(); } catch (Exception ignored) {}
			in = null;
			out = null;
			// socket 변수가 가리키는 주소를 null 로 바꾸는 것,
			// 객체를 아무도 참조하지 않으면 그 주소값을 GC가 알아서 메모리에서 제거
			socket = null;
			broadcastDeviceList(); // 연결 해제 후 브라우저에 목록 갱신 전송
		}
	}

	// ============================================================
	// 외부 공개 유틸 메서드
	// ============================================================

	/**
	 * 현재 TCP 연결된 리더기 ID 목록 반환 (정렬됨)
	 * var : 자동추론타입, Map.Entry<String, DeviceClient>  인 셈
	 * entrySet() : map 순회 시, key와 value를 한 쌍으로 묶어서 꺼내는 방법
	 */
	public List<String> getConnectedDeviceIds() {
		List<String> result = new ArrayList<>();
		for (var entry : clients.entrySet()) {
			DeviceClient c = entry.getValue();
			if (c != null && c.isAlive()) {
				result.add(entry.getKey());
			}
		}
		java.util.Collections.sort(result);
		return result;
	}

	/**
	 * 연결된 리더기 목록을 JSON 문자열로 반환
	 * 예: {"type":"deviceList","devices":[{"id":"reader-1"},{"id":"reader-3"}]}
	 * broadcaster.accept() 에 담김
	 */
	public String buildConnectedDeviceListJson() {
		List<String> ids = getConnectedDeviceIds(); // ids = ["reader-1", "reader-3", "reader-5"]
		StringBuilder sb = new StringBuilder();
		sb.append("{\"type\":\"deviceList\",\"devices\":["); // js단 드롭다운 용
		for (int i = 0; i < ids.size(); i++) {
			if (i > 0) sb.append(",");
			sb.append("{\"id\":\"").append(esc(ids.get(i))).append("\"}");
		}
		sb.append("]}");
		return sb.toString();
	}

	/**
	 * 브라우저로 연결된 리더기 목록 전송
	 * 연결/해제 시 호출하여 브라우저가 최신 목록을 갖게 한다
	 */
	public void broadcastDeviceList() {
	    broadcaster.accept(buildConnectedDeviceListJson());
	}

	// ============================================================
	// 내부 유틸 메서드
	// ============================================================

	/** 바이트 배열을 원하는 길이만큼 복사 */
	private static byte[] copyOf(byte[] src, int newLen) {
		byte[] dst = new byte[Math.max(newLen, 0)]; // 가장 큰 수 반환, 음수방지
		//            (원본, 원본시작 idx, 목적지, 목적지시작 idx, 실제복사길이)
		System.arraycopy(src, 0, dst, 0, Math.min(src.length, dst.length)); //복사 길이가 어느 한쪽 배열보다 크면 ArrayIndexOutOfBoundsException 발생
		return dst;
	}

	/** 브라우저로 info 타입 메시지 전송 */
	private void pushInfo(String deviceId, String msg) {
        broadcaster.accept(
        		"{\"deviceId\":\"" + esc(deviceId) +
        		"\",\"type\":\"info\"," +
        		"\"ts\":\"" + Instant.now() +
        		"\",\"msg\":\"" + esc(msg) + "\"}");
	}

	/**
	 * 브라우저로 데이터 메시지 전송
	 * @param type "rx"(수신), "tx"(송신), "hb"(heartbeat)
	 * @param text 텍스트 표현
	 * @param hex  HEX 표현 (예: "41 4C 49 56 45")
	 */
	private void pushJson(String deviceId, String type, String text, String hex) {
        broadcaster.accept(
        		"{\"deviceId\":\"" + esc(deviceId) +
        		"\",\"type\":\"" + type +
        		"\",\"ts\":\"" + Instant.now() +
        		"\",\"text\":\"" + esc(text) +
        		"\",\"hex\":\"" + esc(hex) + "\"}");
	}

	/** JSON 문자열 이스케이프 처리 */
    private static String esc(String s) {
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n");
    }

	/**
	 * 바이트 배열을 HEX 문자열로 변환
	 * @param spaced true면 공백 구분 (예: "41 4C 49 "), false면 붙여서 (예: "414C49")
	 */
	private static String bytesToHex(byte[] bytes, boolean spaced) {
		// true면 2자리+공백, false면 2자리만
		StringBuilder sb = new StringBuilder(bytes.length * (spaced ? 3 : 2));
		for (int i = 0; i < bytes.length; i++) {
			/*
			*   bytes[0] = 0x3A = 58 → 부호있는 byte라도 양수이므로 int 변환 시 그대로
			*  int 형태: 0000 0000 0000 0000 0000 0000 0011 1010
			*  & 0xFF  = 0000 0000 0000 0000 0000 0000 1111 1111
			*  결과    = 0000 0000 0000 0000 0000 0000 0011 1010 = 58
			*  양수라 변화 없음. 의미는 하위 8비트만 남기는 것.
			* */
			int v = bytes[i] & 0xFF; // 부호 없는 바이트 값 (0~255)
			if (spaced && i > 0) sb.append(' ');

			/*
			*   >>> 4   (오른쪽으로 4칸, 왼쪽은 0으로 채움)
			*        = 0000 0000 0000 0000 0000 0000 0000 0011
			*  & 0xF = 0000 0000 0000 0000 0000 0000 0000 1111
			*  결과  = 0000 0000 0000 0000 0000 0000 0000 0011 = 3
			* */
			// 숫자를 해당 진법의 문자로 변환하는 Java 내장 함수
			sb.append(Character.forDigit((v >>> 4) & 0xF, 16)); // 상위 4비트, 오른쪽 이동, 0 채움
			/*
			*   v & 0xF — 하위 4비트 추출
			*  v       = 0000 0000 0000 0000 0000 0000 0011 1010
			*  & 0xF   = 0000 0000 0000 0000 0000 0000 0000 1111
			*   결과   = 0000 0000 0000 0000 0000 0000 0000 1010 = 10
			* */
			sb.append(Character.forDigit(v & 0xF, 16));         // 하위 4비트
		}
		return sb.toString().toUpperCase();
	}

	/** InterruptedException 무시하는 sleep
	 *  현재 스레드를 지정한 시간만큼 일시 정지시키는 Java 내장 메서드
	 * */
	private static void sleep(long ms) {
		try {
			Thread.sleep(ms);
		/*
		* thread.interrupt(); // 외부에서 이 스레드 깨워!
		* 이때 sleep()이 InterruptedException을 던집니다.
		* */
		} catch (InterruptedException ignored) {}
	}
}
