' Start the QMT shared-memory endpoint health collector at logon (hidden).
' Reads XtClient_FormulaOutput logs only; never pings the single-slot shm
' channel, so it is safe while traders/bridges are running.
' No CurrentDirectory: a working directory on the \\wsl$ symlink makes
' child python.exe exit rc=5 at startup.
Set sh = CreateObject("WScript.Shell")
sh.Run """C:\Users\shuyolin\.workbuddy\binaries\python\versions\3.13.12\pythonw.exe"" ""D:\trading\quant-data-engine\scripts\qmt_endpoint_monitor.py""", 0, False
