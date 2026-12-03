from uhf.reader import *


def handlerOnClient(readerSerialNumber: str, client: GClient):
    print(readerSerialNumber, "=====", client.readerName)

    # 断链事件
    client.callTcpDisconnect = callTcpDisconnect
    # 标签上报事件
    client.callEpcInfo = receiveEpc
    # 标签上报结束事件
    client.callEpcOver = receiveEpcOver

    # 一个设备对应一个client，获取client后可以自主集合保存,通过client对象发送各种操作指令(参考开发包其它示例)
    # 请勿在任何事件里调用同步消息sendSynMsg，可以采用异步调用!!!


def callTcpDisconnect(readName: (), client: GClient):
    print("断开连接", readName, client.serialNumber)
    client.close()  # 释放资源


def receiveEpc(epcInfo: LogBaseEpcInfo):
    print(epcInfo.epc, "--->", epcInfo.readerSerialNumber)


def receiveEpcOver(epcOver: LogBaseEpcOver):
    print("receiveEpcOver", end="\n")


# 盘点
def inventory(client: GClient):
    msg = MsgBaseInventoryEpc(1, 1)
    if client.sendSynMsg(msg) == 0:
        print(msg.rtMsg)


# 停止盘点
def stopInventory(client: GClient):
    stop = MsgBaseStop()
    if client.sendSynMsg(stop) == 0:
        print(stop.rtMsg)


if __name__ == '__main__':
    g_server = GServer()
    g_server.callGClientConnected = handlerOnClient
    if g_server.openServer(8160):
        print("开始监听")
    else:
        print("监听失败")
