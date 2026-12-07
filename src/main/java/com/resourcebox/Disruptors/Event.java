package com.resourcebox.Disruptors;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * 링버퍼 슬롯 하나에 들어가는 이벤트 객체입니다.
 *
 * <p>Disruptor가 기동할 때 링버퍼 크기만큼 미리 만들어 두고 재사용합니다. 발행할 때마다 새 이벤트 객체를 만들지 않고,
 * 슬롯의 {@code data}만 바꿉니다.</p>
 *
 * <p>스레드 간 가시성: {@code data}는 volatile이 아니지만, 생산자의 {@code RingBuffer.publish()}와 소비자의
 * sequence 확인이 happens-before 관계를 만들기 때문에 핸들러는 발행된 값을 정확히 읽습니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
@NoArgsConstructor
@AllArgsConstructor
@Getter @Setter
public class Event<T> {

	/** 발행된 데이터. 체인 처리가 끝날 때까지 생산자가 변경하면 안 됩니다. (Lombok getter/setter) */
	private T data;

	/**
	 * 데이터 참조를 해제합니다.
	 *
	 * <p>{@link ClearingEventHandler}가 체인 마지막에서 호출합니다. 처리가 끝난 데이터를 링버퍼가 계속 참조하면
	 * 슬롯이 재사용될 때까지 GC가 회수하지 못하므로, 큰 payload의 보존 기간을 줄이기 위해 사용합니다.</p>
	 */
	public void clear() {
		this.data = null;
	}

}
