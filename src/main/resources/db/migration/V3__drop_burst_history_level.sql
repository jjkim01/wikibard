-- 글로벌 속보 구분을 없애면서 속보 범위(level)와 참여 언어 수(active_wiki_count)를 지운다
ALTER TABLE burst_history DROP CONSTRAINT ck_burst_history_level;
ALTER TABLE burst_history DROP COLUMN level;
ALTER TABLE burst_history DROP COLUMN active_wiki_count;
