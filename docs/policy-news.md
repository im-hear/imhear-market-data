# 최신 정책뉴스 (#71)

저장소 루트에서 색인용 DB 계정으로 아래 명령을 주기 실행한다.

```sh
uv run python -m imhear_market_data.rag.policy --days 7 --limit 10
```

[정책뉴스 목록](https://www.korea.kr/news/policyNewsList.do)의 최근 기사 중
본문에 공공누리 제1유형 텍스트 이용 표시가 있는 문단만 수집한다.
네이버 검색 요약, 이미지, 캡션, 무표시 기사는 제외한다. 출처 표기에는
대한민국 정책브리핑, 원문 링크, 이용 유형을 유지한다. 발행 시각은 기사 메타데이터를 쓴다.
종목은 config/news-kospi-targets.json의 숫자 6자리 코드와 3자 이상 정식 명칭으로
제한하며 여러 종목은 별도 문서로 저장한다. checked, approved, changed, failures로
조회·허용·저장·실패 건수를 구분한다. 변경된 문서는 #70 Worker가 다시 색인한다.
과거 기사의 이용 조건 변경은 별도 검토 후 withdraw로 회수한다.
