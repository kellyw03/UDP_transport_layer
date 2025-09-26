sudo apt update

sudo apt install python3 iptables python3-pip python3-dev python3-
sudo apt install libnfnetlink-dev
sudo apt install libnetfilter-queue-dev

python3 -m venv venv
source venv/bin/activate
pip install netfilterqueue
