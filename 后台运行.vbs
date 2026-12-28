Set fso = CreateObject("Scripting.FileSystemObject")
scriptDir = fso.GetParentFolderName(WScript.ScriptFullName)
Set sh = CreateObject("WScript.Shell")
sh.CurrentDirectory = scriptDir

On Error Resume Next
sh.Run "pythonw server.py", 0, False
If Err.Number <> 0 Then
    Err.Clear
    sh.Run "pyw -3 server.py", 0, False
End If
If Err.Number <> 0 Then
    Err.Clear
    sh.Run "python server.py", 0, False
End If
If Err.Number <> 0 Then
    MsgBox "Python 3 not found. Please install Python 3 and check 'Add to PATH'.", vbExclamation, "GoldTick"
End If
