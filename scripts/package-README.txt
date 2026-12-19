두 컴퓨터 성능 측정 (x86_64 리눅스, WSL 포함). 설치할 것은 없고, 접속하는 컴퓨터에 python3만 있으면 됩니다.
두 컴퓨터 모두 랜선으로 연결하고, 다른 프로그램은 닫으세요.

두 컴퓨터에서 같은 파일의 압축을 푸세요.
  tar xzf ticker-relay-bench.tar.gz && cd ticker-relay-bench

1. 서버 컴퓨터 (리눅스)
  nproc; hostname -I                              <- CPU 수와 IP를 적어 두세요
  ./relay --host 0.0.0.0 --threads 4 --rate 100   <- 켜 둔 채로 두세요 (--threads는 CPU 수보다 1 작게, 최대 7)

2. 접속 컴퓨터 (리눅스 또는 WSL)
  python3 bench.py . --url ws://서버IP:8080/ticker --grid 500:100,1000:100,1500:100

3. 서버에서 Ctrl+C로 relay를 끄고 relay-go를 켠 뒤, 2번을 한 번 더 실행하세요.
  ./relay-go --host 0.0.0.0 --threads 4 --rate 100
  (주소의 포트는 같은 8080입니다)

보내 주실 것
  - 접속 컴퓨터에 생긴 results 폴더의 json 파일 2개
  - 두 컴퓨터의 CPU 이름 (lscpu), 랜 속도 (cat /sys/class/net/랜장치이름/speed)

접속이 안 되면 서버에서 방화벽을 확인하세요: sudo ufw allow 8080/tcp (측정 후: sudo ufw delete allow 8080/tcp)
1Gbps 랜에서는 1500명 부근에서 네트워크가 먼저 찰 수 있습니다.
