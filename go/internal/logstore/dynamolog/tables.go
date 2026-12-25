package dynamolog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// TableAdmin is the subset of the DynamoDB client CreateTables and DeleteTables use.
type TableAdmin interface {
	CreateTable(ctx context.Context, in *dynamodb.CreateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DeleteTable(ctx context.Context, in *dynamodb.DeleteTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	dynamodb.DescribeTableAPIClient
}

var _ TableAdmin = (*dynamodb.Client)(nil)

// CreateTables creates the log and snapshot tables (on-demand billing) and waits until both are
// active. A table that already exists is left as it is. It is for tests and local development
// against DynamoDB Local; production tables come from Terraform (which also turns on PITR).
func CreateTables(ctx context.Context, db TableAdmin, tables Tables) error {
	for _, t := range []struct{ name, sortKey string }{
		{tables.Log, attrSeq},
		{tables.Snapshots, attrSnapSeq},
	} {
		_, err := db.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:   aws.String(t.name),
			BillingMode: types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{
				{AttributeName: aws.String(attrRoom), AttributeType: types.ScalarAttributeTypeS},
				{AttributeName: aws.String(t.sortKey), AttributeType: types.ScalarAttributeTypeN},
			},
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String(attrRoom), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String(t.sortKey), KeyType: types.KeyTypeRange},
			},
		})
		var inUse *types.ResourceInUseException
		if err != nil && !errors.As(err, &inUse) {
			return fmt.Errorf("dynamolog: create table %q: %w", t.name, err)
		}
		if err := dynamodb.NewTableExistsWaiter(db).Wait(ctx,
			&dynamodb.DescribeTableInput{TableName: aws.String(t.name)}, time.Minute); err != nil {
			return fmt.Errorf("dynamolog: wait for table %q: %w", t.name, err)
		}
	}
	return nil
}

// DeleteTables deletes both tables; a table that does not exist is not an error. For tests.
func DeleteTables(ctx context.Context, db TableAdmin, tables Tables) error {
	var errs []error
	for _, name := range []string{tables.Log, tables.Snapshots} {
		_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
		var missing *types.ResourceNotFoundException
		if err != nil && !errors.As(err, &missing) {
			errs = append(errs, fmt.Errorf("dynamolog: delete table %q: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
