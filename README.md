# Reliable UDP Transport Layer 
This project transfers different types of files (.jpg, .ogg, .ogv) reliably between multiple peer nodes using a custom transport layer built on UDP. All reliability mechanisms are implemented manually.

### Notes
My work is **tcpserver.py**, built upon a template. Other included files for testing are not my work, and were provided.

## Specifications:
1. **Reliable Transfer:** The protocol can handle at least 5% packet loss and ensures files are received completely.  
2. **Multiplexing:** All traffic (sending and receiving) occurs through a single UDP port, even for multiple simultaneous transfers.  
3. **Simultaneous Transfers:** Supports at least five concurrent file transfers between peers.  
4. **Custom Packet Protocol:** Inspired by TCP concepts (handshake, sequence numbers, states), but fully implemented over UDP.  

## Transport Protocol
- Build on UDP sockets only
- Implements reliability mechanisms:
    - Sequence numbers for packet tracking
    - Acknowledgments (ACKs) for received packets
    - Retransmissions on packet loss (ARQ)
- Handles multiple simultaneous transfers using one port.
- Packet format and connection states inspired by TCP.

## Node Configuration
Each node reads a **JSON configuration file** specifying:  
- Node hostname and port  
- List of content files available  
- Neighbor peer information

## How to operate
* Test files for nodes and tests are provided by the course and are not my work. 
* In runtest.sh, select the tests you want to run by commenting out the others.
* Run runtest.sh.