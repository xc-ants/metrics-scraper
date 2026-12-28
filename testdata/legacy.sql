UPDATE nodes SET time='2026-01-01 00:00:00';
UPDATE pods SET time='2026-01-01 00:00:00';
INSERT INTO pods VALUES('uid-web','web','demo','app','250','1024','0','2026-01-01 00:01:00');
INSERT INTO pods VALUES('uid-other','other','demo','app','0','4096','0','2026-01-01 00:00:00');
