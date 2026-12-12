// Rideau Canal Skateway - all Azure resources in one deployment.
param location string = resourceGroup().location
param suffix string = substring(uniqueString(resourceGroup().id), 0, 6)
param hubLocation string = 'canadacentral'
param iotSku string = 'F1'

var hubName = 'rideau-iot-${suffix}'
var cosmosName = 'rideau-cosmos-${suffix}'
var storageName = 'rideaustore${suffix}'
var jobName = 'rideau-asa'
var planName = 'rideau-plan'
var webName = 'rideau-dashboard-${suffix}'

resource hub 'Microsoft.Devices/IotHubs@2023-06-30' = {
  name: hubName
  location: hubLocation
  sku: { name: iotSku, capacity: 1 }
  properties: {
    eventHubEndpoints: { events: { retentionTimeInDays: 1, partitionCount: 2 } }
  }
}

resource cosmos 'Microsoft.DocumentDB/databaseAccounts@2024-05-15' = {
  name: cosmosName
  location: location
  kind: 'GlobalDocumentDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    locations: [ { locationName: location, failoverPriority: 0 } ]
    capabilities: [ { name: 'EnableServerless' } ]
    consistencyPolicy: { defaultConsistencyLevel: 'Session' }
  }
}

resource db 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-05-15' = {
  parent: cosmos
  name: 'RideauCanalDB'
  properties: { resource: { id: 'RideauCanalDB' } }
}

resource coll 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-05-15' = {
  parent: db
  name: 'SensorAggregations'
  properties: {
    resource: {
      id: 'SensorAggregations'
      partitionKey: { paths: [ '/location' ], kind: 'Hash' }
    }
  }
}

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: { minimumTlsVersion: 'TLS1_2', allowBlobPublicAccess: false }
}

resource blobSvc 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource archive 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobSvc
  name: 'historical-data'
}

resource job 'Microsoft.StreamAnalytics/streamingjobs@2021-10-01-preview' = {
  name: jobName
  location: location
  properties: {
    sku: { name: 'StandardV2' }
    compatibilityLevel: '1.2'
    eventsOutOfOrderPolicy: 'Adjust'
    eventsOutOfOrderMaxDelayInSeconds: 10
    eventsLateArrivalMaxDelayInSeconds: 10
    outputErrorPolicy: 'Drop'
    inputs: [
      {
        name: 'iothub-input'
        properties: {
          type: 'Stream'
          datasource: {
            type: 'Microsoft.Devices/IotHubs'
            properties: {
              iotHubNamespace: hub.name
              sharedAccessPolicyName: 'iothubowner'
              sharedAccessPolicyKey: hub.listKeys().value[0].primaryKey
              endpoint: 'messages/events'
              consumerGroupName: '$Default'
            }
          }
          serialization: { type: 'Json', properties: { encoding: 'UTF8' } }
        }
      }
    ]
    outputs: [
      {
        name: 'cosmos-output'
        properties: {
          datasource: {
            type: 'Microsoft.Storage/DocumentDB'
            properties: {
              accountId: cosmos.name
              accountKey: cosmos.listKeys().primaryMasterKey
              database: 'RideauCanalDB'
              collectionNamePattern: 'SensorAggregations'
              documentId: 'id'
            }
          }
        }
      }
      {
        name: 'blob-output'
        properties: {
          datasource: {
            type: 'Microsoft.Storage/Blob'
            properties: {
              storageAccounts: [ { accountName: storage.name, accountKey: storage.listKeys().keys[0].value } ]
              container: 'historical-data'
              pathPattern: 'aggregations/{date}/{time}'
              dateFormat: 'yyyy/MM/dd'
              timeFormat: 'HH'
              authenticationMode: 'ConnectionString'
            }
          }
          serialization: { type: 'Json', properties: { encoding: 'UTF8', format: 'LineSeparated' } }
        }
      }
    ]
    transformation: {
      name: 'Transformation'
      properties: {
        streamingUnits: 3
        query: loadTextContent('query.sql')
      }
    }
  }
  dependsOn: [ coll, archive ]
}

resource plan 'Microsoft.Web/serverfarms@2023-12-01' = {
  name: planName
  location: location
  sku: { name: 'F1' }
  kind: 'linux'
  properties: { reserved: true }
}

resource web 'Microsoft.Web/sites@2023-12-01' = {
  name: webName
  location: location
  properties: {
    serverFarmId: plan.id
    siteConfig: {
      linuxFxVersion: 'NODE|20-lts'
      appSettings: [
        { name: 'COSMOS_ENDPOINT', value: cosmos.properties.documentEndpoint }
        { name: 'COSMOS_KEY', value: cosmos.listKeys().primaryMasterKey }
        { name: 'COSMOS_DATABASE', value: 'RideauCanalDB' }
        { name: 'COSMOS_CONTAINER', value: 'SensorAggregations' }
        { name: 'SCM_DO_BUILD_DURING_DEPLOYMENT', value: 'true' }
      ]
    }
  }
}

output hubName string = hub.name
output cosmosName string = cosmos.name
output storageName string = storage.name
output webName string = web.name
output webUrl string = 'https://${web.properties.defaultHostName}'
