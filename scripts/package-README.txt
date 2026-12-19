두 컴퓨터 성능 측정 (x86_64 리눅스, WSL 포함)

두 컴퓨터 모두 랜선을 연결하고, 다른 프로그램은 닫으세요. 설치할 것은 없고, 접속하는 컴퓨터에 python3만 있으면 됩니다.

[두 컴퓨터 모두] 내려받고 압축 풀기
  wget https://github.com/ieum-cpp/ticker-relay/releases/download/bench-20261220/ticker-relay-bench.tar.gz
  tar xzf ticker-relay-bench.tar.gz
  cd ticker-relay-bench

[서버 컴퓨터] CPU 수와 IP 확인
  nproc
  hostname -I

[서버 컴퓨터] 서버 켜기 (켜 둔 채로 두세요)
  ./relay --host 0.0.0.0 --threads 4 --rate 100

[접속 컴퓨터] 측정 (서버IP는 위에서 확인한 주소로 바꾸세요)
  python3 bench.py . --url ws://서버IP:8080/ticker --grid 500:100,1000:100,1500:100

[서버 컴퓨터] Ctrl+C로 끄고 Go 서버 켜기
  ./relay-go --host 0.0.0.0 --threads 4 --rate 100

[접속 컴퓨터] 같은 명령으로 한 번 더 측정
  python3 bench.py . --url ws://서버IP:8080/ticker --grid 500:100,1000:100,1500:100

[접속 컴퓨터] 보내 주실 파일 확인 (json 파일 2개)
  ls results

[두 컴퓨터] CPU 이름과 랜 속도도 알려 주세요
  lscpu | grep "Model name"
  grep . /sys/class/net/*/speed

--threads는 서버의 CPU 수보다 1 작게, 최대 7로 하세요.
접속이 안 되면 서버에서: sudo ufw allow 8080/tcp
측정이 끝나면: sudo ufw delete allow 8080/tcp
1Gbps 랜에서는 1500명 부근에서 네트워크가 먼저 찰 수 있습니다.
