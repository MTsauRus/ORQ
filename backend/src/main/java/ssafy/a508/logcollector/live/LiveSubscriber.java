package ssafy.a508.logcollector.live;

/** 스트림 연결 하나. 허브 스레드가 부른다 — 막히면 안 된다. */
public interface LiveSubscriber {

    /** 송신 큐에 넣는다. 큐가 가득 차면 false(허브가 느린 클라이언트로 보고 연결을 닫는다). */
    boolean offer(LiveFrame frame);

    /** 허브가 연결을 닫는다(큐 넘침 · 서버 종료). 구현은 연결을 끊고 자원을 돌려준다. */
    void closeByServer(String reason);
}
