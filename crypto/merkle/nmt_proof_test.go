package merkle

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func TestCompareNmtRootHashResult(t *testing.T) {
	for i := 0; i < 12001; i++ {
		ids, dataz := prepareData(i)
		root1 := GenerateBlockDataNmtRootHash(ids, dataz)
		root2 := ParellelGenerateBlockDataNmtRootHash(ids, dataz)
		fmt.Printf("root1 %X, root2 %X \n", root1, root2)
		if bytes.Compare(root1, root2) != 0 {
			panic("not matched")
		}
	}

}

func prepareData(len int) ([]uint64, [][]byte) {
	namespaceId := make([]uint64, len)
	dataz := make([][]byte, len)
	for i := 0; i < len; i++ {
		namespaceId[i] = uint64(rand.Int63n(int64(len/2) + 1))
		data := make([]byte, i+1*2)
		_, err := rand.Read(data)
		if err != nil {
			return nil, nil
		}
		dataz[i] = data
	}
	slices.Sort(namespaceId)

	return namespaceId, dataz
}
