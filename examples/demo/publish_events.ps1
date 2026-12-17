1..10 | ForEach-Object {
    $body = @{
        topic = "demo.events"
        body = @{
            id = $_
            type = "order.created"
        }
    } | ConvertTo-Json -Depth 5

    Invoke-RestMethod `
        -Uri http://127.0.0.1:8081/publish `
        -Method Post `
        -ContentType "application/json" `
        -Body $body | Out-Null

    Start-Sleep -Milliseconds 300
}
