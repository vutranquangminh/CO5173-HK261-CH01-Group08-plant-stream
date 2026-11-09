package com.plantstream;
import com.plantstream.common.QueryValidator;
import com.plantstream.service.LiveSelection;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
class LiveSelectionTest {
    private LiveSelection selection(String section,String solution,String machine,String material,String batch) {
        return LiveSelection.of(new QueryValidator(),section,solution,LocalDate.parse("2026-11-09"),"L1",machine,material,batch);
    }
    @Test void traceBatchChangesCannotFragmentSupplyHistory() {
        assertEquals(selection("supply","A","L1-CAPPER","CAP","one"),selection("supply","A","L2-MIXER","CAP","two"));
    }
    @Test void relevantFiltersAndSolutionsRemainIsolated() {
        assertNotEquals(selection("supply","A","L1-CAPPER","CAP","one"),selection("supply","B","L1-CAPPER","CAP","one"));
        assertNotEquals(selection("supply","A","L1-CAPPER","CAP","one"),selection("supply","A","L1-CAPPER","LABEL","one"));
        assertNotEquals(selection("quality","A","L1-CAPPER","CAP","one"),selection("quality","A","L1-CAPPER","CAP","two"));
    }
}
