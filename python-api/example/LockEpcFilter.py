from uhf.reader import *

if __name__ == '__main__':
    g_client = GClient()
    if g_client.openSerial(("COM3", 115200)):
    # if g_client.openTcp(("192.168.1.168", 8160)):
    # path_list = getUsbHidPathList()
    # if g_client.openUsbHid(path_list[0]):
        # 锁定前请先在访问密码区写入密码

        msg = MsgBaseLockEpc(antennaEnable=EnumG.AntennaNo_1.value, area=EnumG.LockArea_Epc.value,
                             mode=EnumG.LockMode_Lock.value)

        # 匹配TID锁定 E280110520007993A8F708A8 可选参数
        epc_filter = ParamEpcFilter(EnumG.ParamFilterArea_TID.value, 0, "E2801170200002D23BEF08E2")
        msg.filter = epc_filter

        msg.hexPassword = "12345678"

        if g_client.sendSynMsg(msg) == 0:
            print(msg.rtMsg)
        else:
            print(msg.rtMsg)
