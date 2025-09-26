import socket, sys
import time
import struct
import random
import json
import threading

BUFSIZE = 10202  # size of receiving buffer
PKTSIZE = 10200  # number of bytes in a packet
WINDOW_SIZE = 16
IDX_LENGTH = 2 # 2 bytes of packet index
TIMEOUT = 0.5   # timeout time
HEADER_LEN = 5

class Server():
    def __init__(self, config_file):
        #Read the config file and initialize the port, peer_num, peer_info, content_info from the config file
        config_file = open(config_file, "r")
        data = json.load(config_file)
        config_file.close()
        self.port = data["port"]
        self.peer_num = data["peers"]
        self.peer_info = data["peer_info"]
        self.content_info = data["content_info"]

        # establish a socket according to the information
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM) #NOTE THAT THE SOCK_DGRAM will ensure your socket is UDP
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(("", self.port)) #This is the only port you can use to receive

        self.sessions = set() #addr -> index in tx_threads
        self.tx_threads = [] 
        self.server_socket.settimeout(1)   # timeout value

        self.remain_threads = True
        self.cli()
        return
    
    def find_file(self, file_name):
        #A function to find the peer with the file you want
        for peer in self.peer_info:
            peer_content = peer["content_info"]
            if file_name in peer_content:
                found_peer = peer
                break
        return found_peer
    
    # used for syn packet and ack packets
    def format_packet(self, syn, ack, fin, seq_num, ack_num, data):
        # header = flags 1| seq_num 2| ack_num 2
        SYN_FLAG = 0x01
        ACK_FLAG = 0x02
        FIN_FLAG = 0x04
        flags = 0
        if syn:
            flags |=SYN_FLAG
        if ack:
            flags |= ACK_FLAG
        if fin:
            flags |= FIN_FLAG
        if data is None:
            data = b''
        header = struct.pack('>BHH', flags, seq_num, ack_num)
        packet = header + data
        return packet
    
    def read_packet(self, packet):
        header = packet[:HEADER_LEN]
        flags, seq_num, ack_num = struct.unpack('>BHH', header)
        syn = bool(flags & 0x01)
        ack = bool(flags & 0x02)
        fin = bool(flags & 0x04)
        data = packet[HEADER_LEN:]
        return syn, ack, fin, seq_num, ack_num, data

    # requests and receives the file           
    def load_file(self, file_name):

        # find which server has the file
        found_peer = self.find_file(file_name)
        if not found_peer:
            print(f"{file_name} not found in peers")
            return
        
        peer_host = found_peer["hostname"]
        peer_port = found_peer["port"]
        print("found file on ", peer_host, peer_port)

        # establish a client socket for downloading file
        cl_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM) 
        cl_socket.settimeout(3)
        
        # use a connect flag to determine if the file name is sent correctly
        connect_flag = False
        curr_try = 0
        max_tries = 10

        #initial port communication 
        while not connect_flag and curr_try < max_tries:
            # make request to peer for file
            cl_socket.sendto(b"FILE" + file_name.encode(), (peer_host, peer_port))
            print("sent file request to ", peer_host, peer_port)
            try:
                # receive tx_port, use as new address
                init_msg, serv_addr = cl_socket.recvfrom(BUFSIZE)
                #if random.random() < 0.1:
                #    print("Dropped new port")
                #    continue
                init_msg = init_msg.decode()
                print(init_msg)
                if init_msg.startswith("PORT"):
                    tx_port = int(init_msg[4:])
                    tx_addr = (peer_host, tx_port)
                    print("new addr from ", serv_addr, "to ", tx_addr)
                    connect_flag = True
                    break
            except socket.timeout:
                curr_try +=1
                ("did not receive new port number: ", curr_try)
                
        if not connect_flag:
            print("No port connection")
            return
        
        #Initiate three-way handshake and use a connect flag
        connect_flag = False
        curr_try = 0
        while not connect_flag and curr_try < max_tries:
            #syn: send syn packet, update seq number
            syn_pkt = self.format_packet(syn = True, ack=False, fin=False, seq_num=0, ack_num=0, data=None)
            cl_socket.sendto(syn_pkt, tx_addr)
            print("sent syn_packet to ", tx_addr)
            try:
                #syn ack: server receives and sends synack
                synack, dest_addr = (cl_socket.recvfrom(BUFSIZE))
                #if random.random() < 0.1:
                #    print("dropped synack packet")
                #    continue
                syn, ack, _, _, _, _ = self.read_packet(synack)
                print("received synack packet from ", dest_addr)

                # ack: send back an ack packet
                if syn and ack:
                    ack_pkt = self.format_packet(syn = False, ack=True, fin=False, seq_num=0, ack_num=0, data=None)
                    cl_socket.sendto(ack_pkt, tx_addr)
                    print("send ack packet to ", tx_addr )
                    connect_flag = True 
                    break
            except socket.timeout:
                print("Socket timeout on sender threeway_handshake from RX")
                curr_try +=1

        if not connect_flag:
            print("handshake failed at RX")
            return

        data_arr = {} #seq num -> data
        received = set() # list of received seq nums
        packet_num = 0
        cl_socket.settimeout(TIMEOUT)
        # start receiving file
        curr_try = 0
        with open(file_name, "wb") as file:
            while curr_try < max_tries:
                try:
                    data, addr = cl_socket.recvfrom(BUFSIZE)
                    #if random.random() < 0.1:
                    #    print("dropped data packet")
                    #    continue

                    syn, ack, fin, seq_num, ack_num, data = self.read_packet(data)
                    if fin:
                        print("Done writing file")
                        break
                    if seq_num not in received:
                        packet_num += 1
                        data_arr[seq_num] = data
                        received.add(seq_num)
                        # send ack
                        ack_pkt = self.format_packet(syn = False, ack=True, fin=False,seq_num=0, ack_num=seq_num, data=None)
                        cl_socket.sendto(ack_pkt, addr)
                    else: #resend ack?
                        ack_pkt = self.format_packet(syn = False, ack=True, fin=False,seq_num=0, ack_num=seq_num, data=None)
                        cl_socket.sendto(ack_pkt, addr)
                    curr_try = 0
                except socket.timeout:
                    curr_try +=1
                    print("Timeout on receiving file: ", curr_try)
            # assemble file in order
            for seq_num in sorted(received):
                file.write(data_arr[seq_num])

        # transmission complete, close socket
        cl_socket.close()
        
    def read_file(self, file_name):
        #You can write a function that takes the file to be transmitted and converts into chunks of packet_size
        transmit_file = [] 
        try:
            with open(file_name, 'rb') as file:
                while True:
                    chunk = file.read(PKTSIZE - HEADER_LEN)
                    if not chunk:
                        break
                    transmit_file.append(chunk)
        except FileNotFoundError:
            print("File not found")
        return transmit_file

    # sends the file
    def transmit(self, file_name, addr):
        print("Starting transmit ", file_name)

        # create a udp socket for transmission
        tx_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM) 
        tx_socket.settimeout(2)
        tx_socket.bind(('', 0))
        tx_port = tx_socket.getsockname()[1]
        
        connected = False
        handshake_flag = False
        max_tries = 10
        curr_try = 0
        
        # port communication
        while not connected and curr_try < max_tries:
            #send new port number to receiver
            print("new tx_port:", tx_port, " to ", addr)
            self.server_socket.sendto(f"PORT{tx_port}".encode(), addr)
            try:
                #receive initial syn request
                syn_handshake, addr = tx_socket.recvfrom(BUFSIZE)
                #if random.random() < 0.1:
                #    print("dropped SYN packet")
                #    continue
                syn, ack, _, _, _, _ = self.read_packet(syn_handshake)
                print("received syn ", syn_handshake, " from ", addr)
                curr_try = 0

                #send synack back
                if syn and not ack:
                    temp_curr_try = 0
                    while not connected and temp_curr_try < max_tries:
                        synack_pkt = self.format_packet(syn = True, ack=True, fin=False,seq_num=0, ack_num=0, data=None)
                        tx_socket.sendto(synack_pkt, addr)
                        print("sent synack to ", addr)
                        try:
                            #Receive ACK from the same tx_socket and increment window
                            ack_packet, addr = tx_socket.recvfrom(BUFSIZE)
                            #if random.random() < 0.1:
                            #    print("dropped handshake ACK")
                            #    continue

                            syn, ack, _, _, _, _ = self.read_packet(ack_packet)
                            if not syn and ack:
                                connected = True
                                break
                        except socket.timeout:
                            temp_curr_try += 1
                            print("Socket timeout on receiving ACK from handshake")
            except socket.timeout:
                curr_try += 1
                print("Socket timeout on receving threeway_handshake from TX: ", curr_try)
                
        if not connected:
            print("handshake failed from TX")
            return

        print("="* 30) 
        # divide the file into several parts
        transmit_file = self.read_file(file_name)
        packet_num = len(transmit_file)
        print("Read file ", file_name, " len:", packet_num)

        tx_socket.settimeout(TIMEOUT)
        # use a time-out array to record which file is time-out and need to be transmitted again
        timeout = [0] * packet_num
        # -1 indicates received, 0 indicates not transmitted, positive numbers means the time of transmission
        acked = [0] * packet_num # received acks: 0 if not acked, 1 if acked

        lock = threading.Lock()
        lowest_seq_num = 0 #current sequence 
        def transmit_thread():
            nonlocal lowest_seq_num
            #Takes the transmit window and transmits every packet that is allowed to be transmitted
            while True:
                with lock:
                    # end condition
                    if lowest_seq_num >= packet_num: 
                        fin_packet = self.format_packet(syn=False, ack=False, fin=True, seq_num=0, ack_num=0, data=data)
                        tx_socket.sendto(fin_packet, addr)
                        break
                    # recalculate window
                    window_start = lowest_seq_num
                    window_end = min(lowest_seq_num + WINDOW_SIZE, packet_num)
                for i in range(window_start, window_end):
                    with lock:
                        #transmit if unseen or timedout
                        if acked[i] == 0 and (timeout[i] == 0 or TIMEOUT < time.time() - timeout[i]):
                            timeout[i] = time.time()
                            data = transmit_file[i]
                            packet = self.format_packet(syn=False, ack=False, fin=False, seq_num=i, ack_num=0, data=data)
                            tx_socket.sendto(packet, addr)
                            #print("sent packet: ", i)
        
        def ack_thread():
            nonlocal lowest_seq_num
            while True:
                with lock:
                    # stop condition
                    if lowest_seq_num >= packet_num: 
                        break
                try:
                    data_ack, _ = tx_socket.recvfrom(BUFSIZE)
                    #if random.random() < 0.1:
                    #    print("DROPPED ack")
                    #    continue
                    syn, ack, fin, seq_num, ack_num, data = self.read_packet(data_ack)

                    # acknowledge ack
                    if ack and not syn and ack_num >= 0:
                        with lock:
                            if acked[ack_num] == 0:
                                acked[ack_num] = 1
                                timeout[ack_num] = -1
                                while lowest_seq_num < packet_num and acked[lowest_seq_num] == 1: # move lowest window forward if possible
                                    lowest_seq_num += 1
                except socket.timeout:
                    pass
        
        #Create TX and RX threads and start doing it
        transmit_thread = threading.Thread(target=transmit_thread)
        ack_thread = threading.Thread(target= ack_thread)
        transmit_thread.start()
        ack_thread.start()
        
        #When done transmitting, close the threads.
        transmit_thread.join()
        ack_thread.join()
        tx_socket.close()
        #print("timeout:", timeout)
        #print("acked:" , acked)
        print("done transmitting")
        

    def listener(self): # listen to the socket to see if there's any transmission request
        #Do any initializations that you want
        while self.remain_threads:
            file_name = ""
            try:
                #Receive the file name and requesting address from the UDP
                file_name, addr  = self.server_socket.recvfrom(BUFSIZE)
                #if random.random() < 0.1:
                #    print("dropped file name request")
                #    continue
            except socket.timeout:
                pass
            
            if file_name == "":
                pass
            elif file_name.startswith(b"FILE") and addr not in self.sessions : # new file request
                file_name = file_name[4:].decode()
                print(self.port, ":STARTING TRANSMISSION received filename ", file_name, " from ", addr)
                self.sessions.add(addr)
                #Create a transmit thread (HINT : you can have a large array of transmit threads if you want) and start it
                transmit_thread = threading.Thread(target=self.transmit, args = (file_name, addr))
                self.tx_threads.append(transmit_thread)
                transmit_thread.start()        
                
        return
    
    def cli(self):  # cli interface for input of the file name
        listen_thread = threading.Thread(target=self.listener)
        listen_thread.start()

        while self.remain_threads:
            command_line = input()
            if command_line == "kill":  # for debugging purpose
                self.remain_threads = False
                #join threads
                for thread in self.tx_threads:
                    thread.join()
                return
            #Otherwise it is a file name!
            # initiate transmit request
            print("Requesting file ", command_line)
            self.load_file(command_line)


        #Exit stuff if you have some?
        return


if __name__ == "__main__":
    server = Server(sys.argv[1])