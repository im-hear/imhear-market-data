# 뉴스 AI 요약 제공 여부 · 2026-12-14

현재 사용하는 NAVER API HUB 뉴스 검색 API의 공식 응답 필드는
title, originallink, link, description, pubDate다.
별도 AI 요약 필드나 기사 본문은 없다.

- [공식 뉴스 응답 명세](https://api.ncloud-docs.com/docs/naver-api-hub-search-news)
- [현재 API HUB 약관](https://xv-ncloud.pstatic.net/images/provision/NAVER_API_%C3%AC%C2%84%C2%9C%C3%AB%C2%B9%C2%84%C3%AC%C2%8A%C2%A4_%C3%AC%C2%9D%C2%B4%C3%AC%C2%9A%C2%A9%C3%AC%C2%95%C2%BD%C3%AA%C2%B4%C2%80_APIHUB_261001_KR_clean_v2_1791769880751.pdf)

공식 명세의 description은 검색어별 제공 패시지다.
이미 PostgreSQL의 검색 스냅샷과 이벤트 searchMatches.summary에
summaryType=provider-search-snippet으로 저장하고 있다.
AI 요약으로 이름을 바꾸거나, 본문 대신 입력해 본문 기반 요약을 생성한 것으로 표시하지 않는다.

이번 요청의 “받을 수 있다면 저장”에 대해 현재 제공자의 AI 요약 데이터는 제공되지 않는 것으로 확인했다.
별도 LLM 호출·본문 크롤링·유료 요약 API 신청은 추가하지 않았다.
API HUB 검색 특약1.3은 검색 데이터를 AI 입력에 사용하는 행위에 제한을 명시한다.
기존 저장소의 이용 조건 확인 사항도 유지한다.

후속으로 AI 요약을 연결하려면 요약 데이터와 활용 권한을 제공하는 출처 또는 별도 허가된 입력,
요약 제공자의 인증·모델·호출 예산을 먼저 정한다.
그때 기사 버전·출처·모델·생성 시각·요약 상태를 원천과 분리해 저장하고,
요약 실패가 뉴스 원천 적재를 막지 않도록 별도 Worker로 구성한다.
AI-011/019/025/027의 본문 의존 범위는 팀에서 명세를 다시 확인할 항목이다.
