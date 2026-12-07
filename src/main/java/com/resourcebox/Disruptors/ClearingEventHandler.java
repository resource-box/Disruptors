package com.resourcebox.Disruptors;

/**
 * 체인 마지막에서 이벤트의 데이터 참조를 해제하는 핸들러입니다.
 *
 * <p>{@link Stream}이 핸들러가 2개 이상일 때만 마지막 핸들러 뒤에 자동으로 붙입니다. 별도의 처리 스레드를 하나 사용합니다.
 * 핸들러가 1개이면 붙지 않으므로, 데이터 참조는 슬롯이 재사용될 때까지 남습니다.</p>
 *
 * @param <T> 이벤트 데이터 타입
 */
public class ClearingEventHandler<T> extends Handler<T> {

	/**
	 * 이벤트의 데이터 참조를 해제합니다 ({@link Event#clear()}).
	 *
	 * @param event 체인 처리가 끝난 이벤트
	 */
	@Override
	protected void process(Event<T> event) {
		event.clear();
	}

}
