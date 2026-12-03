from uhf.reader import *
from time import *

if __name__ == '__main__':
    g_client = GClient()
    # if g_client.openSerial(("COM7", 115200)):
    if g_client.openTcp(("192.168.1.168", 8160)):
        # 写入内容,不足一个字节自行右边补0
        data = "12"
        # 1号天线 写user区 起始地址8(byte) 前八个字节为本身TID
        epc = MsgBaseWrite6b(antennaEnable=1, hexMatchTid="E0040000F8B3E808", start=8, hexWriteData=data)
        if g_client.sendSynMsg(epc) == 0:
            print(epc.rtMsg)

        # 断开连接
        g_client.close()
